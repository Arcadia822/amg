---
title: 接口语义
---
# 接口语义

本页记录已确认的行为。**订阅只有一个公开契约**：Agent 用 `amg_subscribe` 创建统一 `Subscription`，`mode` 为 `in-session`（默认）或 `new-session`；两种模式共用发现、取消和只读展示。HTTP 基础路径为 `/api/v1`，另有 `POST /webhook`、`GET /health`、探测接口 `GET /api/v1/hello`、SSE `GET /api/v1/stream` 与静态页面 `/`；MCP 支持 stdio 和 Streamable HTTP `/mcp`，与 CLI 共用工具实现。`GET /api/v1/tool-schemas` 合并通用工具及 App 工具，是扩展注册工具的唯一来源；订阅的 `filters` 按 App 提供字段与枚举，网关运行期校验仍为权威。**调用方用 `X-AMG-Session-ID` 标明会话**，该标识与 MCP 传输会话分离；受保护 App 的凭据通过 `Authorization: Bearer <token>` 或 CLI `--token-file` 提供。CLI 包括 `amg serve --data-dir --listen --retention --config --web-dir [--mode local|hub]`、`amg tool <name> --session <id> --token-file <path> --json <object>`、`amg mcp --url --session --token-file`、`amg session register/end`、`amg agent set`、`amg subscription put/delete`、`amg plugin install/enable/disable/uninstall`。Core 不持有 Harness 启动器；new-session 通过显式注册的 Runtime 执行。实现及本轮验证状态见 [README](../README.md)。

## 会话与接入

AMG 界面统一呈现为订阅者与同一套 Pad 交互。订阅只有一个公开契约：Agent 用 `amg_subscribe` 创建的统一 `Subscription`，`mode` 取 `in-session` 或 `new-session`，两种模式共用同一记录形状、同一发现（`amg_subscriptions`）与取消（`amg_unsubscribe`）入口，内部按 `mode` 决定生命周期与归属。

- **稳定订阅身份（`owner_id`）**：`new-session` 订阅归属一个稳定身份，而不是某一次会话行；持久订阅者不能是一条会话记录。身份由网关解析后持久化，取自登记的 `owner_id` 或触发上下文优先；调用方只持临时会话身份、没有可用启动上下文时，由网关按显式解析出的 harness 与规范化 workspace 派生并保存。它不由模型任意填写，且在注册响应中把解析结果回读给客户端。恢复连接不得静默替换已持久化的 owner 与绑定。因此创建它的会话结束后订阅仍然有效，并可被同一身份的后续会话发现与取消。
- **Agent 设定**：仅 Agent 级订阅者的 Pad 在“订阅规则”左侧提供该入口，Session 级订阅者不显示；仅包含执行目标 `runtime` 与 `harness`、`workspace`、`args` 四个执行参数；Agent 展示名称沿用订阅者标题，不设独立名称或就绪状态控件。Agent 设定只在订阅创建时提供默认值，不是匹配时的实时读取来源。
- **`new-session` 订阅**：`amg_subscribe` 带 `mode: "new-session"` 创建，匹配事件时按创建时快照的启动配置启动全新 Session。启动快照在订阅创建时固定并随所选修订一起保存，之后修改 Agent 设定不会隐式重写已创建订阅的启动配置。每个新匹配事件启动一次，同一事件对同一订阅不重复触发。
- **`in-session` 订阅**：默认模式，归属调用的会话本身，随该会话结束失效；匹配事件只计入该会话红点，`enable-notify: true` 时才投递通知。它不会因创建它的会话结束而触发任何新会话。
- **`once` 与 `deadline`（两种模式通用）**：`once: true` 的订阅在被首个匹配事件选中即终止，静默红点与通知都只发生一次；`deadline` 是可选 RFC3339 时间（须在未来），到期即终止。事件按网关到达时间（`received_at`）参与判定：只有到达时间早于截止的事件才匹配，截止时刻起进入到期，恢复索引也不会补投旧事件。终止只针对未来动作，已启动会话不受影响；一次终止只有一个结果（`consumed` / `expired` / `cancelled` 先到者生效），已终止的订阅不会因再次修改配置而复活，须用新订阅 ID 重新开始。
- **会话**：Agent 在 Harness 中的一次工作上下文，可以是人直接启动的会话，也可以是 `new-session` 订阅 on event 启动的新会话。两种模式订阅的状态（红点、通知、已看）都按会话计，Harness 实例是运行这些会话的宿主。

| 接入方式 | 范围 | 已确认行为 |
| --- | --- | --- |
| Runtime 与 Harness 扩展 | 新会话创建与会话内接入 | Runtime 按订阅快照的 `runtime`、`harness`、`workspace` 和 `instruction` 创建交互式 Session，回报真实会话引用和入口；Harness 扩展负责权威会话登记、代传会话标识、实时概要注入与结束上报。扩展绑定当前 Runtime、harness 和 workspace，网关拒绝覆盖绑定 |
| MCP 或 CLI | 单个会话 | 已启动的新会话或已有会话自己调用工具（如 `amg_open` 读取完整事件、`amg_subscribe` 创建或管理订阅），没有插件注入；无绑定上下文时可显式给出 setup |

沙盒里的 Harness 实例同样适用：镜像预装扩展，由 Runtime 托管实例生命周期。AMG 只在 `new-session` 订阅匹配事件时向指定 Runtime 交付创建请求，不直接运行 Harness，不恢复已结束的旧 Session。OMP 是本轮真实用户旅程的 Harness；其他接入的历史事实不作为本轮 Runtime 集成证据。

会话标识显式传递：HTTP 与 MCP 工具读取 `X-AMG-Session-ID`，CLI 使用 `--session` 或 `AMG_SESSION_ID`，与 MCP 传输层 session 分离。会话登记另用 `owner_id`（稳定归属）、`launch_settings`（可继承的 `runtime` / `harness` / `workspace` / `args`）与 `launch_bound`（标记插件绑定：插件登记为 true，通用 CLI 登记不设绑定）；`settings` 保留给 Agent 级 UI 设定，两者语义分离。与已登记绑定冲突的 `runtime` / `harness` / `workspace` / `args` 由网关显式拒绝，不静默丢弃。OMP 权威登记、托管启动、模型内 amg_open/amg_send 已实测；pi 扩展登记、模型内 amg_apps 与结束上报通过；Codex 从 thread.started 获取权威 ID，托管登记与结束上报通过。Codex queue/模型内工具、pi 托管注入及其余 Harness 未验证能力见 [能力记录](development/harness-capabilities.md)，不从启动能力推导注入支持。

### Runtime 执行目标（已批准；2026-10-16 当轮验收通过，通用协议）

`new-session-setup` 增加 `runtime`，指定由插件注册的 Runtime。每次新会话创建都必须确定 Runtime，本机执行同样适用。已绑定启动身份的会话可省略 `runtime`（沿用该会话的启动绑定），没有启动上下文的独立调用方必须在 setup 中显式给出已注册 Runtime；解析顺序是请求字段、创建会话的启动绑定与登记上下文，然后才是归属 Agent 设定的默认值。`runtime` 与 `harness`、`workspace`、`instruction` 一起进入订阅创建时的启动快照，后续注册或配置变更不能静默替换既有订阅的执行目标。

Runtime 负责创建、托管和结束会话，并提供会话的展示与交互入口。`harness` 指定在 Runtime 内使用的 Agent 宿主，`workspace` 由选定 Runtime 按其执行环境解释。AMG 保存订阅、匹配事件、交付创建请求并关联启动结果，不执行 Harness 进程，也不提供本机 runner 兜底。

插件通过现有 stdio JSON-RPC 声明 Runtime。网关后台持续探测 `runtime.status`；只有成功的在线报告更新最后心跳，失败保留最后成功时间并显示离线。创建使用 `runtime.create_session`，不确定结果通过只读 `runtime.request_status` 查询原请求。心跳、交付尝试、创建回执与 Harness 登记开始执行分别记录。Runtime 创建结果的取值是 `created`（含真实 `session_ref` 与合法 `entry`）、`rejected`（Runtime 明确拒绝）与 `unknown`；触发记录自身的取值是 `pending`（索引恢复时保留触发意图、不执行交付）、`launching`（已交付、结果未定）、`started`（Harness 已按 trigger 登记）、`failed`（发送前已知不可达或 Runtime 明确拒绝）与 `unknown`（写后丢失回执）。

创建请求 ID 随触发稳定保存。Runtime 回报 `created` 必须提供真实 `session_ref` 和可校验的入口对象 `entry`（`kind` 为 `url` 时带非空 `url`，`kind` 为 `command` 时带非空 `command` 命令行参数数组）；创建回执与 Harness 登记是两个独立事实，Harness 按 trigger 登记后才另记 `started`。入口只需对本机用户真实可用，不要求直接连到会话所在主机：远端会话可以由 Runtime 返回本机客户端的命令（例如本机 Tern 窗口切换到该会话），而只读核对与清理由 Runtime 自己的引用按目标主机建立连接。发送前已知不可达或 Runtime 明确拒绝记 `failed`，发送后丢失回执记 `unknown`；只查询原请求，不自动重发创建，不退回网关 runner。旧 `new-session` 快照缺少 Runtime 时保留启用状态与历史，后续匹配给出可见失败，不自动改派任一具体 Runtime。

Runtime 提供方是独立可选插件，互不依赖，Core 不依赖任一具体 Runtime。2026-10-15 批准的通用协议在 2026-10-16 当轮以 Herdr 作为临时适配执行目标，覆盖本机 OMP 与 `host-c1` / `box-c1`，并通过当轮验收；该结论不延续到新增提供方。新增 Tern Runtime Provider（`examples/plugins/tern_runtime`）正按同一通用协议实施，使用独立 Runtime ID（`tern-local` / `tern-host-c1` / `tern-box-c1`）以映射实际的本机 / `host-c1` / `box-c1` 目标；Runtime ID 是冻结快照的持久身份，跨全部已安装插件保留、停用也不释放，因此不复用旧 ID，旧快照与历史保持原样。设备侧卸载仅使对应目标不可用，不等于卸载或删除插件。当轮环境基线位于 `.amg/logs/verify-amg/journey-preflight/runtime-environment-current.json`；Herdr 当轮实现与真实交互结果已于 2026-10-16 记录：本机 D、`host-c1` V6 与 `box-c1` V8 原生旅程通过自主首轮、返回入口交互、去重与取消，证据见 `.amg/logs/verify-amg/inbox-runtime-1792062490154/final-runtime-matrix.json`，不沿用旧 runner 的通过结论。Tern 的真实验收证据待主协调器在完成的 E2E 运行后补齐，未验收前不宣称通过。

## 部署模式与远端接入

`amg serve --mode local|hub`（或 `AMG_MODE`）声明部署语义：`local` 为默认，`hub` 表示一台常开 Hub。鉴权由独立选项 `--auth-mode none|device_oauth`（或 `AMG_AUTH_MODE`、配置文件 `auth_mode`）控制，默认 `none`，本机 loopback 始终保持零鉴权。两种部署模式共用同一管理面与工具面；`hub` 体现在 `GET /api/v1/hello` 的 `mode` 与运维告警上，不代表反向执行能力。

- `GET /api/v1/hello` 返回 `name` / `version` / `protocol` / `mode` / `auth_mode` / `trusted_network`。`auth_mode` 为 `"none"` 或 `"device_oauth"`；`amg connect` 在登记会话前先做兼容性探测（`name = "amg"` 且协议一致），否则以 stage `connection` 失败。`trusted_network` 在 `auth_mode=none` 且非 loopback 监听时输出无鉴权告警；开启 `device_oauth` 时明确回报 OAuth 2.0 Device Flow 已启用。
- 监听地址只由 `amg serve --listen` 决定，CLI 是唯一写入入口。管理 API 不提供配置导入/恢复入口，也不能改变监听地址，因此不存在经 API 远程开启对外监听的路径；需要对外监听必须在本机重启进程。
- 非 loopback 监听且 `auth_mode=none` 时 `serve` 在 stderr 与 `hello` 同时给出无鉴权告警。`--mode hub` 却绑定 loopback、或绑定 `0.0.0.0` / `::` 通配地址时另有明确告警：远端客户端必须使用该主机的具体可达地址，而不是 loopback 或通配地址。
- 远端客户端以同一 `AMG_URL`（或 `--url`）指向 Hub，CLI、stdio MCP、OMP/Pi 扩展与 `amg setup` / `amg doctor` 共用该地址；省略 scheme 时按 `http://` 补全，URL 不接受 userinfo 凭据（凭据只走 `AMG_TOKEN_FILE` 或 `amg connect` 保存的 `0600` 设备令牌）。
- 本阶段验收只覆盖已有远端会话的消息收发与未读红点：`amg_send` 写入事件，接收方 `amg_apps` 的红点增加，`amg_open` 才标已读；Hub 不在远端机器上执行命令，也没有反向执行通道。只读查询不改变目标会话的已读状态。

### 远端 Hub OAuth 2.0 Device Flow（RFC 8628）

当网关以 `--auth-mode device_oauth` 启动时（可选 `--auth-static-token-file` 或 `AMG_AUTH_STATIC_TOKEN_FILE` 指定 `0600` 静态 `admin` Bearer 令牌），非免鉴权路由要求来自可信 loopback（校验 `RemoteAddr`、拒绝代理转发头、校验 `Host`）或携带有效 Bearer 令牌。免鉴权路径仅包括 `GET /health`、`GET /api/v1/hello`、`GET /auth/device`、`POST /webhook`、`POST /api/v1/auth/device/code`、`POST /api/v1/auth/device/token`。

- **设备授权与令牌管理接口**：
  - `POST /api/v1/auth/device/code`（限流，默认每 IP 10/min、全局 60/min；仅允许 `client` scope）：申请设备码，返回 `device_code`、`user_code`、`verification_uri`、`verification_uri_complete`、`expires_in`、`interval`。
  - `POST /api/v1/auth/device/token`（`grant_type = urn:ietf:params:oauth:grant-type:device_code`）：轮询兑换一次性 `access_token`，同时返回 `token_type`、`token_id`、`device_name`、`scope`；错误码遵循 RFC 8628（`authorization_pending`、`slow_down`、`access_denied`、`expired_token`、`invalid_grant`）。
  - `GET /api/v1/auth/device/pending`（管理权限）：列出待审批设备码元数据。
  - `POST /api/v1/auth/device/approve`（管理权限，支持可选可读 `token_id`；缺省派生 `dev-<slug>`）：审批设备码。
  - `POST /api/v1/auth/device/deny`（管理权限）：拒绝设备码。
  - `GET /api/v1/auth/tokens`（支持 `?include_revoked=1`，管理权限）：列出已签发设备令牌元数据（永不返回原文或哈希）。
  - `DELETE /api/v1/auth/tokens/{id}`（管理权限）：吊销指定设备令牌。
  - `GET /auth/device`（CSP nonce 加固、无外部资源依赖）：本机浏览器审批页，支持预填 `?user_code=...`。
- **`X-AMG-App-Token` 凭据隔离**：`device_oauth` 模式下，HTTP `Authorization: Bearer <token>` 专用于 Hub OAuth 身份认证，不再流入 `AccessContext.Token`；受保护 App 接收方凭据（如具名 Inbox token）必须通过独立的 **`X-AMG-App-Token`** 请求头传递，避免两类凭据混用或泄露。`AccessContext.Management` 仅在可信 loopback 或持有 `admin` scope 的静态令牌时为 `true`。

### 事件驱动 SSE（`GET /api/v1/stream`）

`GET /api/v1/stream` 用于 Web UI 等订阅端感知网关状态变化，采用**事件驱动**而非周期轮询：

- 连接建立后立即刷新 `: connected\n\n` SSE 注释行（不触发刷新事件）。
- 网关对产生状态变更的 `POST`/`PUT`/`PATCH`/`DELETE`（状态码 `< 400`；跳过 `/heartbeat`、`/api/v1/auth/device/{code,token}` 及只读工具调用）触发内部变更通知，经默认 `120ms` 防抖窗口合并后向所有订阅端推送：
  ```text
  event: change
  data: {"seq":<uint64>}
  ```
- 空闲期间每 `25s` 发送 `: keepalive\n\n` 保持连接活跃。

## 红点与通知

AMG 采用**事件渐进式披露**向 Agent 交付信息：保存事件与生成模板概要本身不触发模型，只有订阅开启通知或 `new-session` 订阅匹配事件才唤醒已有会话或启动新 Session，且主动送入上下文的都只是概要与标识，完整原始事件按需通过 `amg_open` 读取。

### new-session 订阅触发新 Session

`mode: "new-session"` 的订阅在匹配事件时创建新会话。当新事件匹配启用中的 `new-session` 订阅时：

- 默认每个新匹配事件触发创建一次新 Session；同一事件重送（或去重合并后）不会对同一订阅重复触发。取消订阅只停止未来动作，不终止已经启动的会话。
- AMG 记录事件触发关联，向快照指定的 Runtime 交付创建请求。启动配置固定为创建订阅时解析的 `runtime`、`harness`、`workspace`、`instruction`，`args` 沿用已有配置；初始输入只传入**事件概要 + 事件标识 + 处理指令**，原事件按需读取。
- Harness 权威登记后，触发事件与新 Session 建立关联，并在新会话中计入未看红点。建立关联或传入初始输入不算已看；新会话的 Agent 调用 `amg_open` 或清除红点时标已看。
- `enable-notify` 只控制通知，不控制是否启动：`false`（默认）仍然启动新会话，只是不为该触发事件建立通知；`true` 会额外为触发事件在新会话中建立一条通知。已作为初始输入传入的触发事件不会被 Harness 再注入一次。
- Runtime 不可达、快照无效或创建被明确拒绝时，保留原事件与可见失败；发出请求后回执丢失记结果未知，不伪报成功，也不自动重试创建。

- 每个 `new-session` 订阅带一个启动预算：默认每 1 小时（按时钟对齐的固定翻滚窗口）最多 10 次启动，可用 `launch-budget` 的 `limit` 与 `window` 覆盖，缺省字段取默认值。显式 `0`、显式 `null`（整个预算对象、`limit` 或 `window`）、未知字段与不可解析的窗口在 HTTP、CLI、MCP 与配置文件入口一律拒绝，不会静默夹到默认值或忽略拼错的字段；省略的字段在序列化往返中保持省略，合法的缺省请求不会被重新编码成非法请求。
- 预算随订阅修订冻结：修改只影响之后收到的事件，已记录的触发保留自己的判断。预占发生在派发事务内、与创建请求的记录同生共死，因此重启不会凭空多出额度；只有确定未发出时（Runtime 在任何发送前就答复不可用）才把这一次退回它被预占的原窗口，发送后结果未知或发送后被拒绝都保留预占，因为那些请求可能已经创建了会话。退回按原窗口识别，窗口已结束或计数器已被替换时不会落到新窗口。升级前留下（尚无窗口期限）的旧计数器按订阅修订历史恢复计费窗口的期限并持久保存，缩短窗口永远不能刷新仍在运行的旧窗口；历史无法说明窗口时按默认窗口保守收束，不会永久锁死。
- 超额事件保留原事件与可见失败且不补跑：窗口重置只接纳新事件，被拒事件不会在之后启动。取消订阅只停止未来匹配；尚未结束的窗口连同其用量继续保留，同一 ID 重建订阅不会刷新已经花掉的预算。

### 投递保护：汇总窗口与免打扰

`delivery-policy` 是订阅修订上的可选投递保护，缺省关闭并完全保持既有行为。它只影响唤醒时机，不改变事件原文、红点或已读状态；策略随订阅修订冻结，修改只影响之后收到的事件，已打开的窗口继续按其冻结策略判定。

- 字段为 `window-seconds`（0 至 86400 的整数，0 表示不汇总）与 `dnd`（`start`、`end` 为严格两位数字的 `HH:MM` 墙钟，`tz` 为必填且显式的 IANA 时区）。`window-seconds` 按数字字面量精确判定：数学上为整数的 `1.0`、`1e2` 归一为整数，`1.0000000000000001` 与 `1e-9999` 不因浮点舍入或下溢被当作整数，小数值一律拒绝；`HH:MM` 不接受带符号或补位变体（如 `+1:00`、`-0:00`），`tz` 拒绝宿主相关的 `Local`。`dnd` 的三个字段缺一不可；`start == end`、非法时刻与未知时区被拒绝；未知键与显式 `null`（策略对象、`window-seconds`、`dnd` 或 `dnd` 的任一字段）在 HTTP、CLI、MCP 与配置文件入口一律拒绝，不会静默忽略或取默认值。工具 Schema 发布的字段与运行期解码保持一致。
- 汇总窗口按 UTC epoch 对齐并固定翻滚：同一订阅修订、同一窗口内的匹配事件只产生一次唤醒。`in-session` 在窗口结束时写入一条汇总通知，标题说明事件条数，正文按收集顺序列出事件 ID（超过 100 条时内联前 100 条并给出剩余条数），等待中的 `amg_wait` 恰好返回这一次通知。窗口内每条事件仍是独立的未看红点，可分别 `amg_open`，打开一条不会标记其余事件。
- `new-session` 的同一窗口只记录一个触发、扣减一次启动预算并向 Runtime 发一次创建请求；汇总概要、冻结的 instruction 与窗口内全部事件 ID 一起进入创建请求，不按事件逐个重复创建。
- 免打扰在窗口到期时刻按 `tz` 的墙钟判定，区间为半开的 `[start, end)`，`end` 不晚于 `start` 表示跨午夜。到期落在时段内的窗口落 `blocked` 并记录可读原因：不唤醒、不启动新会话，时段结束后也不自动补发；`in-session` 的通知与红点保留可见，`new-session` 另在触发记录上记 `failed` 与同一原因且不扣预算。未配置汇总窗口的订阅在时段内仍生成通知/红点，但不唤醒等待方。
- 取消订阅、停用或归属会话结束发生在窗口中途时，窗口在同一事务内落 `blocked`（原因为取消或结束），之后不会投递；已经投递的窗口不受影响。窗口身份含服务端为每次订阅生命周期生成的世代，客户端可回放的 `created_at` 不参与判定；生命周期以订阅 ID 为界，已终止的记录不再匹配也不再开新窗，续订须用新订阅 ID 才能自成新窗、不继承旧窗口。
- 窗口到期由调度器以至多一次 claim 推进；进程在 claim 与决策之间退出时，启动对 `due`/`dispatching` 只恢复一次。停机期间到期的窗口在重启后按原事件 ID 顺序投递一次，再次重启不会重复。
- 可见原因：`GET /api/v1/subscriptions?owner_id=<owner>` 的每条记录带只读 `delivery` 摘要（`state`、`window_ends_at`、`event_count`、`blocked_reason`），管理界面的订阅只读列表显示同一份字段；`new-session` 的投递阻止原因同时出现在对应触发记录的 `error`。五个运行期状态与原因来源见 [数据模型](data-model.md) 的投递窗口状态机。

操作示例：

```sh
# 会话内订阅：60 秒汇总窗口 + Asia/Shanghai 22:00-08:00 免打扰
curl -s -X POST "$AMG_URL/api/v1/subscriptions" -H 'Content-Type: application/json' -d '{
  "owner_id":"<session id>","app":"github","mode":"in-session","enable-notify":true,
  "delivery-policy":{"window-seconds":60,"dnd":{"start":"22:00","end":"08:00","tz":"Asia/Shanghai"}}
}'
# 同一个策略经 Agent 工具面创建
amg tool amg_subscribe --session <session id> --json \
  '{"app":"github","enable-notify":true,"delivery-policy":{"window-seconds":60}}'
# 读取最新窗口状态与可见原因
curl -s "$AMG_URL/api/v1/subscriptions?owner_id=<owner>" | jq '.[] | {id, delivery}'
```
### 会话内的静默红点与通知

会话内的事件交付借用手机的两种机制，支持从 `amg_apps`（未看计数）→ `amg_app` / `amg_notifications`（模板概要列表）→ `amg_open`（字段与分页原始详情）逐级披露：

- **红点（静默 Event）**是 `in-session` 订阅的默认行为：订阅到的每条事件都计入对应应用的未看数，完整保留在应用事件列表中，不唤醒 Agent，也不会因未开启通知而丢失。
- **通知**是订阅上可开启的行为（`enable-notify`）：事件到达时携带模板概要与事件标识尝试唤醒已有会话中的 Agent。以后可以在订阅上增加其他行为，红点始终存在。

会话通知触发时，持久展示与实时概要输入分别处理：

- 事件进入该会话的通知列表；
- 会话扩展正在监听时，尝试向当前会话注入模板概要和事件标识；交付类别按 Harness 在发送时读取的会话状态决定：OMP 空闲会话用裸 `triggerTurn` 起轮（用户中断后宿主压制自动续跑，此时 `aside` 只排队不唤醒），忙碌会话用 `aside`，前台工具继续运行，消息在下一 step 边界注入并结束正在阻塞的 `wait`；Pi 0.84.1 只能用 `followUp` 在宿主队列排到本轮 yield。已被宿主接受的输入不会因清除或合并而撤回；
- 无扩展的 CLI/MCP 形态下，会话等待中的 `amg_wait` 调用直接返回这条通知。

没有监听或断线期间错过的实时通知不补投；重新监听、查询通知或历史、重建索引均不重新注入。通知展示和保留期内事件仍可主动查询。宿主接受、失败与结果未知据实际回执区分，网络写入成功不等于宿主接受。注入、wait 返回或新会话初始输入不算已看；已看及通知接受均不表示业务完成。

## Agent 工具

| 工具 | 对应手机行为 | 返回或作用 | 改变的状态 |
| --- | --- | --- | --- |
| `amg_apps` | 看桌面 | 各应用的未看数 | 无 |
| `amg_app` | 打开一个应用 | 默认 `scope: received` 查看当前会话收到的概要；显式 `retained` 按 App 授权范围分页补取保留历史 | 无 |
| `amg_open` | 点开一条事件 | 字段与分页的原始事件 | 事件标为已看，红点减一，它的通知一并消失 |
| `amg_notifications` | 下拉通知中心 | 当前通知的概要列表 | 无 |
| `amg_clear` | 清除 | 按事件、应用或全部清除通知或红点 | 清通知不标已看；清红点将对应授权范围的事件标已看 |
| `amg_wait` | 亮屏 | 有界等待下一条通知，返回通知概要和事件标识 | 无 |
| `amg_subscribe` | 通知设置 | 创建订阅：`app`、`mode`（省略时取 App 声明的默认模式，当前内置 App 默认均为 `in-session`；可选值受 App 交付声明约束）、`filters`、`enable-notify`（省略时取 App 声明的默认通知，显式 `false` 保持关闭）、`once`（默认 false）、`deadline`（RFC3339，须在未来；空串与 null 拒绝）、可选的 `delivery-policy`；`new-session-setup` 与可选的 `launch-budget` 仅 `new-session` 使用，`channel` / `behaviors` 仅 `in-session` 使用 | 创建一条订阅记录 |
| `amg_subscriptions` | 通知设置 | 无参数，返回调用方可管理的订阅记录数组，含 `status`（`active` / `consumed` / `expired` / `cancelled`）、`expired_at`、`terminated_at` 与 `terminal_event_id` 生命周期事实，以及 `delivery` 窗口摘要 | 无 |
| `amg_unsubscribe` | 通知设置 | 用 `subscription_id` 取消任一模式的未来动作，做调用方归属校验 | 该订阅失效 |
| `amg_send` | 发送消息 | 基础五入参（`format`: `amg.message.v1`、`target`、`title`、`content`、`data`）及可选扩展参数（`mode`: `send`/`reply`/`update`、`message_id`、`reply_to_event_id`、`reply_in_thread`、`render_mode`: `card`/`text`、`card`）；`target` 只解析具名 `inbox.<id>`、Inbox 资源 ID 或注册 App 资源 ID，`session.<id>` / `agent.<owner>` 默认地址、裸会话 ID 与 `channel:<name>` 一律拒绝。具名 Inbox 为单向投递（不接受回复、更新或卡片扩展），`reply_to` 为空；支持外发编排的渠道 App（如 `lark`）需绑定一致 `owner_id` 的在线授权会话方可调用，并返回平台 `message_id` / `conversation_id` 回执（回复模式同时写入独占认领与 `verified` 证据；`update` 模式通过 `Im.Message.Patch` 原地更新交互卡片且不伪记 `verified`）。`from` 与 `reply_to` 由 Core 按已登记发送会话生成，`correlation_id` 由 Task 等拥有请求-回答关系的工具填写，三者都不接受模型参数 | 写入事件、通过授权渠道外发或原地更新卡片 |
| `amg_inbox_create` | 申请收件箱 | Inbox App 提供，仅接收 `name`，返回资源与订阅 token；不自动订阅 | 创建 App 资源 |
| `amg_task_message` | 任务内问答 | `task_id`、`content`、可选 `data`；不接收 sender/recipient，两个参与者由 Task 记录派生。仅在 Task 为 `accepted` 时可用，`reply_to=agent://@amg/<task_id>`，不落离线队列 | 追加一条私有受众 `task.message` 事件并尝试一次实时帧 |
| `amg_runtimes` | 发现执行目标 | 返回插件声明的 Runtime、支持的 Harness、在线状态及最后成功心跳 | 无 |
| `amg_agent_claim` | 认领稳定 Agent 名称 | 传入 `name`。若当前由 agy 会话持有，可以立即接管。其他活跃会话须心跳失联超过 2 分钟才可接管 | 更新归属，断开旧端点并取消旧会话的活跃 `in-session` 订阅 |

CLI 提供同一组语义，可以同步等待，也可以由 Harness 放进异步任务。工具不要求 MCP Tasks。事件何时进入上下文由 Harness 与适配器决定。`new-session` 订阅触发的新 Session 启动后，Agent 同样使用 `amg_open` 传入初始输入中的事件标识读取完整事件。订阅在管理界面 Pad 中以只读列表展示（含状态、截止/到期时间与投递窗口摘要），Agent 设定仅在 Agent 级订阅者显示；两者都不由会话内的工具修改。持久配置由 JSON 配置文件（`amg serve --config`，结构为 `agents[]` / `subscriptions[]` / `plugins[]`，行字段为 `id` / `owner_id` / `mode` / `app` / `filters` / `enabled` / `enable-notify` / `once` / `deadline` / `new-session-setup` / `delivery-policy` / `launch-budget`）与 CLI（`amg subscription put ID --json <object>` / `amg subscription delete ID`）维护，界面不提供编辑入口；配置解码拒绝未知字段，`once` / `deadline` 的显式 `null` 在配置、管理 API 与工具入口一律拒绝，旧 `rules[]` 会显式报错而不是被静默忽略。`new-session` 订阅归属稳定身份，创建它的会话结束后同一身份的后续会话仍可发现（`amg_subscriptions`）并取消（`amg_unsubscribe`）；已结束的调用方可以读取历史，但不能创建或取消订阅。

## 通知概要

通知和应用内的事件列表使用同一种概要：标题加正文，由应用的模板生成，不调用模型。

- 标题可选，缺省时使用应用名。
- 标题与正文超出长度上限时由 AMG 截断，插件不必自己处理。实现上限为标题 40、正文 120 个 Unicode 字符（常量 `plugin.MaxTitleRunes` / `MaxBodyRunes`），对所有订阅者与通知通道一致。
- 概要不完整时带 `summary.truncated: true`：按上限截断，或正文只是非文本内容的占位（如飞书图片的「(image 消息)」）。完整概要省略该字段。OMP/Pi 扩展只在概要不完整或正文为空时，在注入的通知后附一句改用 `amg_open` 读取全文的提示；完整概要不再附提示。
- 完整内容通过 `amg_open` 获取。

同一应用里，合并键相同的新通知替换旧通知。旧事件仍在应用的事件列表和历史中，红点不受替换影响。这样 Agent 回来时看到的是最新的 CI 结果，而不是已经过时的失败。

## 订阅与交付契约

- **统一订阅记录**：两种模式共用 `id`、`mode`、`owner_id`、`created_by_session_id`、`app`、`filters`、`enable-notify`、`once`、`deadline`、`new-session-setup`（仅 `new-session`）、`enabled`、`created_at`、既有 `channel` / `behaviors`（仅 `in-session`），以及服务端持有的 `status`、`expired_at`、`terminated_at`、`terminal_event_id`；空字段在输出中省略。`enable-notify` 只决定通知，不决定是否启动新会话。非法组合被拒绝：`new-session` 带 `channel` / `behaviors`、`in-session` 带 `new-session-setup`、或在 setup 中给 `args`（`args` 由归属的 Agent 设定继承，不作为模型输入）。
- **App 交付模式声明（FAC-19）**：每个 App 在自己的声明里声明 `delivery`：`modes`（支持的模式，现为 `in-session` / `new-session`）、`default_mode`、`default_notify`，并可用 `by_event_type` 按事件类型收窄支持模式。App 声明目录是唯一权威：插件编译时缺声明或声明非法（未知模式、默认模式不在 `modes`、按事件类型的模式越出 `modes`、事件类型不在 Schema 派生目录）即显式加载失败，不留兼容默认。Core 的全部订阅创建与修改入口统一校验：未知模式直接拒绝并列出已知模式，未被 App（或所选事件类型）声明的模式被拒绝且错误列出该 App 支持的模式；filters 通过 `type` eq/in 选中多个事件类型时逐类校验，没有 `type` 过滤时按 App 声明的全部事件类型校验。请求省略 `mode` / `enable-notify` 时取 App 默认，显式 `true` / `false` 不被默认覆盖；历史已建订阅的修订事实保留，不重发旧事件、不回放会话，仅新的创建/修改按声明校验。
- **`new-session` 订阅**归属稳定 `owner_id`，而不是某次会话行：创建它的会话结束后订阅继续生效。启动配置是订阅创建时的快照，之后修改 Agent 设定不会隐式重写它。停用或取消只影响未来到达的事件是否触发新 Session，不终止已经启动的会话；`once` 在首个匹配事件被选中时即终止（启动结果如实记录，不自动重试），`deadline` 到期后不再匹配。
- **`in-session` 订阅**归属具体运行中的会话，会话结束时失效，且不会拉起已结束的旧会话。连接断开不等于会话结束；只有显式 finalization 才置为 `ended`，`idle` 与无活动阈值尚未实现。结束后的 Session 不可重新登记或连接，已授权历史仍可读取，产生副作用的操作被拒绝。
  `POST /api/v1/sessions/{id}/end` 的 Session 调用方必须以 `X-AMG-Session-ID` 指明自身，并携带当前 `X-AMG-Endpoint-Generation` 或 `X-AMG-Endpoint-Claim`；两者同时提供时必须匹配。claim 的取得与保留见[端点所有权契约](../extensions/README.md#notification-path)。仅当 Session 从未取得端点所有权且请求未携带 generation 时，尚无 receipt 的 claim 才可用于显式结束；一旦存在所有权，未知或过期的证明均被拒绝。可信管理面和 Runtime 进程退出报告仍可不带 Session header 与端点证明显式结束会话。
- **agy 心跳**：插件通过 `/api/v1/sessions/{id}/endpoint/heartbeat` 回应 SSE 保活挑战。独立的 `/api/v1/sessions/{id}/heartbeat` 对 agy 会话返回 `404`，旧版插件收到后会停止定时发送。
- 会话不再因登记自动获得任何地址订阅：命名 Inbox 必须由会话在请求中同时出示该实例的 token 与精确 `(owner_id, harness, canonical workspace)` tuple 显式订阅；`task.message` 由 Task App 的两参与者受众直接投递，不需要也不可能靠订阅创建。
- 订阅由会话用 `amg_subscribe` 创建和调整（`new-session` 需要稳定身份），`amg_subscriptions` 发现、`amg_unsubscribe` 取消，管理界面对所有订阅只读展示（复用原会话订阅的规则列表逻辑），配置经 JSON 配置文件与 CLI 写入，管理界面不提供编辑入口。
- 多个接收者（多个会话或 `new-session` 订阅）匹配同一事件时各自独立处理：各会话独立维护红点与通知状态，各命中的启用 `new-session` 订阅按各自快照独立触发一次新 Session，不采用竞争消费。
- 同一应用按网关接收顺序交付，不承诺跨应用全局顺序。
- 默认只交付订阅建立（或配置启用）之后的事件。更早的事件通过历史查询获取，不计入红点，也不补触发新 Session。
- 交付、通知、注入及 Runtime 创建回执不证明 Agent 已看或业务完成。已看表示该 Session 已确认事件不再需要关注，由 `amg_open` 或清红点产生；业务请求、进度与完成由显式载荷及 Factory/Runtime 解释。
- **人作为接收者的集中提问（Ask User Question，待设计）**：多个沙盒或后台 Session 经 Mac App 或 IM 向人发起提问时，Question 是需回答的结构化 Event（概念状态含未回答、已回答、返回失败，待设计），绑定持久问题标识与原提问 Session 标识，按“问题概要 → 选项与详情”渐进披露；人回答后只回传给原提问 Session 并由对应 Harness 适配器继续（不混入 `new-session` 订阅启动规则），若原 Session 已结束或不可达则记录返回失败，不伪报成功，也不自动转为启动新 Session。普通 Event 通知不等于已实现 Question 闭环，Mac App 回答入口与 IM 双向适配待验证，本轮原型未覆盖集中问答。

过滤支持嵌套字段的 `eq` 和 `in`，多个条件全部满足，在订阅与工具参数中即为 `filters`（`[{path, op, value}]`，空数组表示该应用全部事件）。匹配严格区分类型：JSON 数值按数值比较（不受字面表示影响），字段缺失不匹配且与 JSON `null` 不同（`null` 只匹配 `null`）。路径为作用于完整 Event JSON 的点分路径（如 `data.check_run.conclusion`），可用字段由应用的 JSON Schema 声明，未知字段与错误类型在入口拒绝。工具 schema 按 `app` 判别分支给出字段与取值枚举；工作区自定义取值保持自由输入，分支限制仍由网关严格校验。

## 应用

| 类型 | 应用 | 说明 |
| --- | --- | --- |
| 内置 | Inbox | App 维护命名资源、稳定地址、关闭状态与 token；接收为普通 `in-session` 订阅，已绑定 profile 的实例同时要求精确 tuple；发布是地址单向投递 |
| 内置 | Unrecognized | `/webhook` 未被插件认领或被 App 规范化拒绝的入站暂存，只读排障，只声明 `in-session` 且默认不通知 |
| 内置 | Task | 单接收者派活与回执闭环；事件按精确参与者或父回执受众私有投递，工具为 `amg_task_create` / `amg_task_update` / `amg_task_message` |
| 内置 | Timer | 单次、周期与 cron 调度，`timer.fired` 到期事件 |
| 归档 | historical | 已退役 App（`agent_message`、`webhook`）的只读历史身份，没有 catalog 条目，不可发布、订阅或规范化 |
| 三方 | GitHub、Linear 等插件 | 定义解析规则、可订阅字段、通知模板与合并键 |

定时任务以后可以作为内置应用加入，首版不做，多数 Agent 已在内部实现。

### 具体 App 的稳定身份归属（FAC-428）

`AppResource.binding_mode="explicit-owner"` 让一个具体外部实例选择 Core 的通用 owner 政策。飞书资源 ID 由平台域名与实际 App ID 确定，`lark` 仍只是逻辑 App。资源发现只返回非秘密元数据；平台凭据和人类收件人沿用已有配置。

绑定通过受信任网络上的 `PUT /api/v1/apps/{app}/resources/{id}/owner`，请求体为 `{"owner_id":"<existing stable Agent ID>"}`。调用不得携带 Session 身份，Core 不能把每个 HTTP 请求都有的 `Management=true` 当作 owner 证明。重复绑定同一身份成功，已有不同 owner 时拒绝。读取、订阅或第一条消息永不认领资源；绑定也不创建订阅或选择 Runtime。

`GET` 同一 `/owner` 路径读回当前非秘密资源元数据。`DELETE` 同一路径也接收 `{"owner_id":"<expected current owner>"}`，仅在期望 owner 一致时解绑；相同空状态可重复返回。解绑只改变未来事件策略，旧 owner 私有事件及工作范围仍保留原受众，不构成历史转移。资源绑定前可经 `resource.binding.validate` 调用来源 App 的只读前置检查；飞书对无实例归属 legacy lane 的阻止与保留例外见[旧线程保留隔离](../examples/plugins/channels/lark/README.md#旧线程保留隔离)，未绑定的连接与原线程继续运行。

Agent 经普通 `amg_subscribe` 指定 `app` 与精确 `resource_id`。已绑定资源只允许真实登记的同 owner 调用方建立接收配置，普通管理配置也须指向同一 owner。`mode=new-session` 继续使用冻结的 `new-session-setup`，每个新匹配事件交给所选 Runtime 创建全新 Session，不寻找某个「当前 owner 会话」。`card.action` 沿用仅 `in-session` 的声明。

**Owner 收件箱（2026-11-13）**：已绑定资源对其 owner 的作用类似收件箱。受众为 `owner` 的事件，若同 owner 没有任何 Session 的 in-session 规则或 new-session 规则匹配，仍投递给该 owner 的「当前 Session」：持有有效端点租约的 Session 中登记最早者；没有在线 Session 时取最新的未结束 Session。投递与规则命中相同：写入 `event_states`、生成通知并推送端点帧，因此 `card.action` 等事件无需订阅即可到达。长期运行的主 Session 不会被同一工作区里后起的临时 Session 接管；其租约失效后由下一个在线 Session 接手，新 Session 以同一 owner 登记即可收件。`explicit_sessions` 受众（`lark_thread_open` 等 `session_scoped` 线程）不受影响，只投递给其所属 Session。同 owner 其他 Session 的规则先命中时视为已认领，收件箱不重复投递。

```json
{
  "app": "lark",
  "resource_id": "<discovered concrete resource ID>",
  "mode": "new-session",
  "filters": [{"path":"type","op":"eq","value":"message.mention"}],
  "new-session-setup": {
    "runtime": "<registered Runtime>",
    "harness": "omp",
    "workspace": "<authorized workspace>",
    "instruction": "Read the triggering event through amg_open."
  }
}
```

App 工具以元数据声明它使用的具体资源，Core 在插件调用和平台副作用之前检查 owner。`lark_thread_open` 代当前 Session 建立精确资源/channel 的 `session_scoped` 临时订阅。原 Session 结束或取消后不再交付，但范围保留为终态事实；晚到线程消息不落入 owner 持久订阅，同 owner 的其他 Session 也不能接管线程。未被 AMG 声明为工作范围的平台线程仍按普通实例事件处理。

Core 在事件准入时冻结稳定 owner 或原 Session 受众。历史、概要、未读、通知、详情与清除均使用相同受众边界，旧接收状态不能越权。替代会话可携带同一稳定 owner，通过 `amg_app {"app_id":"lark","resource_id":"<resource ID>","scope":"retained"}` 主动分页补读普通实例事件；游标绑定实例与授权范围。读取不启动会话、不回放通知，也不继承前任工作线程。

未绑定实例和缺少具体实例证据的旧事件保留原有行为。迁移不根据当前配置猜测历史归属，不自动绑定、不改写历史受众、不终止旧订阅；绑定只控制之后的新实例事件。平台未送入 AMG 的断线消息不属于 retained 保证。实际部署、绑定与回退步骤见[飞书说明](../examples/plugins/channels/lark/README.md)，实施过程不更改共享网关或真实应用绑定。

## 机器人通道能力（bot_channel，FAC-439）

一个 App 可以在 manifest 的 `capabilities` 里声明 `bot_channel`：它的提供方能让某个持久身份掌控**一个具体 IM 通道**，活动 Session 被普通来信唤醒，并用同一个 bot 在原对话回复；换 Session 不要求用户换聊天。声明是提供方能力事实，不包含任何 provider 名单：Core 只校验名字与随声明给出的契约字段，不识别飞书、Slack 或任何具体产品。

```json
{
  "capabilities": [{
    "name": "bot_channel",
    "modes": ["core", "thread", "group", "group_thread"],
    "inbound_event_types": ["message.mention", "message.received"],
    "conversation_field": "data.chat_id",
    "direct_field": "data.chat_type",
    "direct_values": ["p2p"],
    "idempotency_window_seconds": 3600
  }]
}
```

- `modes` 声明提供方实现的对话形态，必填且逐项校验：`core` 是与绑定 owner 的一对一单聊；`thread` 是平台线程或 issue/PR 一类工作项内的会话；`group` 是群聊；`group_thread` 是群内话题线程（Slack、Discord、飞书的「群 + 线程」形态）。未知值、空值与重复项在 `CompileApp` 被拒。模式是提供方能力事实，不是「资源已绑定」或「已通过验证」；`GET /api/v1/channels`（`amg_channels`）原样呈现 `modes`。
- `inbound_event_types` 是承载**真人入站消息**的事件类型；只有这些类型能作为一次双向交换的入站事实。线程回复、卡片回调、通知类事件不在此列，不能当作通过证据。
- **只有 `core` 有 Core 能端到端证明的回复契约**：会话解析、单聊证明、独占认领与验证记录。因此只有声明包含 `core` 时才要求下列字段：
  - `conversation_field` 是事件 `data` 中命名平台会话的点分路径。Core 用它比对回执里的会话 ID，不自行解析 provider 载荷。
  - `direct_field` / `direct_values` 声明「这条事件来自一对一对话」的判定：Core 从事件载荷取出该路径，值必须是声明集合之一。群聊事件因此永远不能被授权成一次 bot channel 回复。Core 不写死 provider 词汇，值由 App 自己给出。这对声明**必须同时存在**：缺少任一字段时 `CompileApp` 直接拒绝，因为这样的提供方可以被发现、被绑定，却永远无法证明单聊，任何回复都会被拒。
  - 每个 `inbound_event_types` 都必须支持 `in-session` 交付：只被 `by_event_type` 改成 `new-session` 的类型无法唤醒一个已经在运行的会话。
- 非 `core` 的声明不要求上述字段，Core 也不读取它们：`thread` / `group` / `group_thread` 的路由、认领、幂等与证据都由 App 在 channel、resource 与订阅之上自行组合。这类提供方可以由 `new-session` 唤起（例如群 @ 启动新会话），不需要 `in-session`。字段一旦声明仍然必须真实：`conversation_field` 与 `direct_field` 必须是 `data` 下、schema 声明为字符串的点分路径，且不含空白或空段——校验与消费读同一个值。`idempotency_window_seconds` 是提供方对「按键去重」的承诺时长，`ambiguous` 只在窗口内允许重发；它可以是 0（未声明，等于不承诺去重），但负数或超过 86400 秒在 `CompileApp` 被拒——声明越界等于把重发授权放大到提供方保证之外。

**三个层级分开记录，永不合并**（`GET /api/v1/channels`、工具 `amg_channels`，输出含上述判定字段）：

1. `supported`：提供方声明了能力（manifest 事实），`modes` 列出它实现的对话形态。
2. `bound`：该具体资源以 `binding_mode="explicit-owner"` 绑定到 owner；可通过受信任的资源管理入口（`amg resource bind/unbind`、`PUT`/`DELETE /api/v1/apps/{app}/resources/{id}/owner`）绑定或解绑，也可由已持有稳定 `owner_id` 的活跃会话通过 `amg_resource_bind` 认领**尚未绑定**的具体资源（已绑定给其他 owner 的资源一律拒绝抢占），不因订阅、读取或第一条消息隐式产生。
3. `verified`：存在**已记录的双向收发**证据，且仅在声明包含 `core` 时可能为真——`thread` / `group` / `group_thread` 没有 Core 可证明的回复契约，历史证据行也不会让它们显示为已验证。只有同时满足以下条件，Core 才写入 `bot_channel_replies`：
   - 调用工具调用的 App 与具体资源，就是 Core 在派发该工具时绑定的一对；回执不能点名另一个 App 或另一个资源；
   - 回执的调用方是当前绑定的 owner 的未结束 Session；
   - 入站事件属于该 App 与该具体资源，类型在 `inbound_event_types` 中，且是直接对话（`direct_field` 命中 `direct_values`）；
   - 该事件**真的唤醒过**这个 Session：`event_states.wake_delivered=1`，只由**投递边界**写入。端点 SSE handler 在把帧交给当前 generation 之前写入该事件的回执（因此 harness 收到帧后立刻回复也能通过），写失败则撤销这一条；长轮询在把通知交还给调用方时写入。入队、通知意图、DND 抑制、尚未关闭的窗口、被替换的 endpoint generation、离线 Session，以及手动读取 retained 事件，都不会写这个事实；被替换的 generation 与写失败的帧都不留下回执。一个窗口唤醒为**每个成员事件**都写回执，而不只是摘要里那个代表事件；
   - 回执声明的平台会话等于事件 `conversation_field` 的值（同一对话，不是临时线程或另一个群）；
   - 平台已接受发送并返回 message id。

**发送前必须先预检**（插件协议 `ctx.channel.prepare`，SDK `ToolCallScope.PrepareBotChannelReply`）：Core 校验上面除「平台已接受」以外的全部事实，然后为该事件写入一条**独占认领**（`bot_channel_reply_claims`），持久化**这次要发送的正文**，返回从事件解析出的会话 ID、幂等键与必须原样发送的 `content`。App 只允许用这个会话、这个键和这段正文发送一次；预检被拒时不得发生任何平台调用。

- 幂等键由 `(app_id, resource_id, inbound_event_id)` 推导，不含回复正文：同一事件无论哪个 Session 回复、正文怎么改写，平台看到的都是同一个键。正文与 `(conversation, content)` 摘要随认领持久化：`unsent`（确定未发送）允许改写正文，新正文与其摘要写回**同一认领**，幂等键不变；`in_flight`/`ambiguous`/`completed` 必须重发已持久化的请求正文，与已存摘要不符的新正文在发送前被拒。
- 认领是有状态的，跨重启与交接保留：`in_flight`（一次发送正在进行，任何其他 Session 都被挡住）、`unsent`（App 证明这次发送肯定没有创建消息，可用同一幂等键重试，正文可改写）、`ambiguous`（尝试结束却没有回执）、`completed`（已有 message id）。已记录 message id 的事件再次预检返回 `replay=true` 与既有 message id，要求 App 不再发送。
- `in_flight` 超过尝试租约（2 分钟）没有任何回执即转为 `ambiguous`。`ambiguous` 只在提供方声明的去重窗口内（capability 的 `idempotency_window_seconds`）允许用同一请求重发，平台按键去重；窗口缺失或已过则拒绝并提示与平台核对，绝不盲目重发。窗口即重发授权，声明值不得为负、也不得超过 86400 秒（一天），越界在 `CompileApp` 被拒。接管另一个 Session 的认领还要求该 Session 经 AMG **不可达**（无新鲜 endpoint 租约、也没有停着的长轮询），仅有会话记录不算存活。
- App 在**确定没有创建消息**时（例如平台 4xx、业务错误码、请求根本没写出）调用 `ctx.channel.abandon` / `ToolCallScope.AbandonBotChannelReply` 释放认领；传输失败、5xx、无法解析的应答属于结果未知，不得释放，只能等租约把认领变成 `ambiguous`。已接受消息的认领不能被释放。
- 发送后的回执走 `ctx.channel.reply` / `ToolCallScope.RecordBotChannelReply`，只用于记录证据并把认领置为 `completed`；未预检的事件、会话不符、第二条 message id，或对 `unsent` 认领提交的回执都会被拒绝。

只读查询当前 Session 自身事实可用工具 `amg_session_facts`（不接受会话 ID，只回答调用方自己），返回 `{"session":{"id","kind","owner_id","status","endpoint_online","lease_expires_at","registered_at"}}`：供上岗/恢复判定「本会话是否仍活动、是否为预期 owner、endpoint 是否仍可投递」，不绑定、不订阅、不改状态。

Core 记录的是「这一次观察到的交换」：单向通知、临时线程、手动补读、仅出站发送、群聊都不是通过证据。重新绑定到另一个 owner 后旧证据不计入新 owner 的 `verified`。

读取 `amg_channels` 本身不绑定资源、不创建订阅、不选择 Runtime；未绑定资源可由当前会话调用 `amg_resource_bind` 自助认领给自身 `owner_id`，或经管理 CLI `amg resource bind` 显式绑定，订阅与 Runtime 选择仍需各自调用。真实 IM 收发仍需在已授权的真实应用上验收：本地隔离夹具只能证明判定逻辑，不能宣称真实通道已通过。

### Inbox 契约（已批准，2026-10-16 已验收）

Inbox 是内置 App，其命名收件箱是 App 资源，不是新的订阅者或 Core 绑定表。本轮按以下已批准契约实施，并已于 2026-10-16 完成实现并通过验收（专用 Inbox transport 40/40，证据见 `.amg/logs/verify-amg/inbox-runtime-1792062490154/inbox-transports/report.json`），真实验收结果与实现状态仍分开记录：

- Inbox 应用提供独立创建工具。Agent 可以在创建时提供 `name`，用于展示和发现。创建结果向创建者下发该 Inbox 的订阅 token，不额外要求外部管理审批，也不自动建立订阅。
- 其他 Agent 调用 AMG 的发现能力时，能够查询已申请的 Inbox，并取得名称、稳定标识和投递所需信息。发现不以预先知道 Inbox 标识、已订阅或已收到消息为前提，发现结果不包含 token。
- Agent 可根据发现结果向选定 Inbox 主动投递，申请方也可以自行公布投递信息。投递须能区分不同 Inbox 实例，不只定位到内置应用。独立程序投递不要求活跃的发送方模型会话。
- 接收统一调用 `amg_subscribe`，指定 Inbox 应用和实例过滤条件。本轮只考虑 `in-session`，复用现有过滤、通知和订阅生命周期，不增加 Inbox 订阅者类型、独立绑定体系或默认的单接收者限制。
- 所有接收 Session 均须在订阅请求中证明持有该 Inbox 的有效 token，包括创建者。token 通过标准请求鉴权通道提供，不作为 `amg_subscribe` 或其他业务工具的参数。创建者可直接使用创建结果中的 token，不需要额外审批或授权交换。**FAC-52 起**，已绑定 profile 的 Inbox 还要求 caller 的精确 `(owner_id, harness, canonical workspace)` tuple 与绑定一致：绑定来自创建时 Core 解析的登记事实，或 `legacy_unbound` 的第一次携带完整 profile 的有效订阅；读取永不绑定，`legacy_unbound` 只保留 token-only 历史读取。
- 非创建者必须从创建者或其他外部渠道取得 token，不能通过 AMG 工具领取、查询或补发。除创建时下发外，Agent 工具不返回 token；人在管理界面可以查看。Inbox 名称、标识、`owner_id`、harness 和 workspace 均不能代替 token 授权。
- Inbox 的注册、生命周期和实例权限由 Inbox 应用维护。地址和已保存消息独立于接收 Session。协调者开新 Session 后，携带从外部取得的同一 Inbox token，通过 `amg_subscribe` 重新接收，无需重新创建 Inbox 或修改发送地址。
- 新会话重新订阅不恢复旧会话的执行上下文，不迁移其他订阅，不清空历史、不自动标记已读或业务处理完成。保存期内遗漏的消息仍须能按游标补取；历史查询与详情读取同样不得绕过 Inbox 权限。

创建工具为 `amg_inbox_create {name}`，返回 `{inbox, token, credential_saved, save}`：`save` 给出 `inbox_id`、`token` 与把凭据存进该长期配置私有存储（`AMG_TOKEN_FILE`）的方式，`credential_saved` 恒为 `false`，因为 AMG 不代写 Harness 原生配置。名称可重复，资源 ID 稳定且唯一。`amg_catalog` 的 App `resources` 公开名称、ID、状态和投递信息，不含 token。Inbox 订阅只接受 `in-session`，实例用 `channel: "inbox.<id>"` 或 `data.inbox_id` 的 eq 条件指明，两者同时出现时必须一致；`in-session` 来自 Inbox 的 `delivery` 声明，由 Core 在所有订阅入口统一校验；`data.inbox_id` eq 由 App 验证 token 后写入规范化 channel，调用方不能伪造内部授权范围。发送沿用 `amg_send`（`target` 直接指定 `inbox.<id>` 或裸资源 ID）或独立程序 `POST /api/v1/events`（使用 `amg.message.v1` 严格新协议），重试用实例范围内的原有 `dedup_key` 或内部操作 ID；退役的 `session.<id>` / `agent.<owner>` 目标被拒绝。

HTTP 请求通过 `Authorization: Bearer …` 授权；OMP、CLI 和 stdio MCP 从私有 `AMG_TOKEN_FILE` 提供凭据，不将 token 写入工具参数、启动指令或事件 Source。订阅、概要列表、未看数、通知、原详情和清除操作均按本次请求重新授权，已有事件状态不构成权限。人在管理面通过 `GET /api/v1/apps/{app}/resources/{id}/credential` 查看 token，或通过 `POST /api/v1/apps/{app}/resources/{id}/close` 关闭资源；管理面无全局管理密钥门禁，依赖受信任网络边界（默认 loopback，非 loopback 监听时启动日志与 `hello` 输出无鉴权提示）。关闭拒绝新发布与新订阅，合法 token 仍可读取保留历史，不提供永久删除。

`amg_app {app_id: "inbox", scope: "retained"}` 及 HTTP `scope=retained` 查询只覆盖本次授权资源，按事件索引升序分页。游标绑定 App、channel 和位置，越权或跨资源游标被拒绝；超过保留范围明确返回历史缺口。查询不产生历史红点或实时输入，新 Session 重订阅也不回放旧通知。Core 使用通用 App 权限与历史能力，不维护 Inbox 专有历史表。

### Inbox 默认地址（2026-10-26 引入，FAC-52 已停用）

`session.<session_id>` 与 `agent.<owner_id>` 曾是每个已登记会话隐式拥有的 Inbox 地址：登记即建立两条 `in-session` 规则，发送按地址投递，读取按登记事实与同 owner 关系授权。FAC-52 把这两类地址作为 Inbox 目的地退役，只保留它们承载过的历史；具名 Inbox 与 Task 作用域消息是当前的两条投递路径。

- **登记不再初始化**：Session 登记只提交会话行，不再创建默认地址规则，也不再维护 `inbox_defaults_done` 完成标记，因此 `amg_subscriptions` 不会因登记而出现 Inbox 行。
- **旧规则停用**：一次性 cutover（`core_migrations.version = "inbox.default_routes.v1"`）在同一 SQL 事务里为存量的自有 `session.<id>` 规则与保留期内全部 `agent.<owner>` 历史写入 `legacy_inbox_read_grants`，以新修订停用这些规则并记录版本。停用后的规则不再匹配新事件，不再产生红点、通知、新订阅或发布权。
- **只读历史**：退役地址的读取只走只读授权：caller 自己物化的 legacy grant，或 Core 在会话表上判定的同 owner 关系（例如 replacement 补读前任会话未处理的消息）。授权只覆盖 cutover 前已保存的事件，不新建订阅、红点或通知，重连也不回放旧通知。
- **发送被拒**：`amg_send` 与 `POST /api/v1/events` 都拒绝 `session.<id>` / `agent.<owner>`，错误提示改用具名 `inbox.<id>`。具名 Inbox 的发布是地址投递，不需要 token，也不授予读取权限。
- **回复地址**：具名 Inbox 投递不合成 `reply_to`（保持为空）；Task 作用域消息使用 `agent://@amg/<task_id>`。`from`、`reply_to`、`correlation_id` 都不接受模型参数，随事件保存在信封中，`amg_open` 详情与发布回执都可见。
- **交付模式**：具名 Inbox 只支持 `in-session`，`new-session` 订阅由统一交付声明校验拒绝。
- **业务载荷**：`data` 是普通 KV，按 JSON 原样保存，超过 float64 范围的整数不丢精度，`mentions` 等键没有特殊语义。

### 入站暂存与历史归档（2026-10-26，FAC-23 已实现）

`POST /webhook` 是 server 自带的入站 endpoint，没有账户/会话凭据门禁（发布本就公开，读取才是受控动作）。已安装插件按自身协议识别请求：识别成功即归该插件的 App；无插件认领、或已认领但被该 App 的规范化拒绝（type/字段/内容不合法）时，请求进入内置 **Unrecognized** App 暂存排障，失败原因与原始字节一并保存，源恒为 `verified=false`：

- **信封**：`data = {format: "amg.unrecognized.v1", reason, detail?, content_type?, payload_encoding, payload}`；`reason` 为 `no_plugin_claimed` / `schema_invalid`。`payload` 无损：合法 JSON 原样内嵌（大整数保精度），UTF-8 文本存为 JSON 字符串，其余字节存 base64。
- **不唤醒、可只读排障**：Unrecognized 只声明 `in-session` 交付且默认不通知，因此暂存请求永远不会启动新会话；显式订阅它的会话可在 `amg_app` / `amg_open` 中看到原因、头部白名单与原始载荷。凭据类请求头（Authorization、Cookie、签名、API key 等）从不落库，普通业务字段不因名称类似密钥而被删。
- **去重只按真实投递身份**：同一次 provider 重试（`X-GitHub-Delivery` / `X-Linear-Delivery` / `X-Delivery-Id` / `X-Hook-Delivery`）按该身份去重；没有投递身份的同内容请求是彼此独立的记录，不做内容哈希去重。
- **历史归档**：一次性迁移把退役 App（`agent_message`、`webhook`）仍可见的事件与通知重写为只读归档身份 `historical`：事件保留原 ID、真实 channel、type、summary、source 与原始载荷，`data = {format: "amg.historical.v1", original: {app_id, type, channel}, payload}`，并向事件流重新发布同一 ID 的消息、在同一事务内切换索引行与流检查点，使详情读取（SQLite 身份 + 流正文）始终一致；`event_states` 与 triggers 不动，未取到的原消息保持原样。归档没有 catalog 条目，只授予读权限：可发现为未看徽标、可按原事件 ID `amg_open`、可 `scope=retained` 分页，但不可发布、订阅或规范化。旧订阅不静默丢弃：`in-session` 且 channel 为 `direct` 的 agent_message 规则迁到 Inbox 的 `session.<owner>` 默认地址，其余（new-session 快照、具名/通配频道）保留原行与快照并追加停用 revision，启动时输出迁移计数供排查。

- **FAC-52 后的默认地址**：上面迁到 Inbox `session.<owner>` 默认地址的旧规则随后由 Inbox cutover 以新修订停用，其读取权转为只读 `legacy_inbox_read_grants`；`historical` 归档本身不受影响，仍只授予读权限。

## 平台接入契约

三方应用可以通过账户连接接入，也可以识别 Webhook 入口收到的请求，一个插件可以两者都支持。

来源 App 可声明 `read_receipts`，在 Agent 的 `amg_open` 成功提交 `seen` 后接收 `event.read {app_id, event}`。Core 持有会话级已读事实，App 只负责平台投影；回调失败不改变读取结果。普通详情查询、通知投递、清除红点不触发平台已读回执。飞书将真人原消息从 `OneSecond` 推进为 `CheckMark`，同一原消息的回执在任一有权会话读取后保持已读；不表示业务完成。

通用 Webhook 入口按请求头和正文交给已安装插件识别，不要求事先连接账户。识别成功的事件归入对应应用，不再出现在 Webhook 应用里；识别失败的保留为原始请求。同一事件经账户连接和 Webhook 两条路径到达时，由插件声明的去重键合并为一条。

入站边界不验签：`POST /webhook` 读取一次原始正文后直接按请求头与正文识别、脱敏入库，`source.verified` 恒为 `false`（记录事实，而非待补齐的校验结果）。签名、token、secret 一类凭据请求头在识别前被剥掉，既不进插件也不落库；App 不能自行把来源标为已验证——插件在识别结果里自报 `verified=true` 也会被网关覆盖。**`source.verified` 只是事实字段，是否拉起新会话由订阅规则决定**（若日后需要接入层策略另立，不在此处隐式承担）。原事件中的 owner、触发者和 installation 按实际字段提取，缺失保持未知。这些身份不等于 AMG 授权账户，不自动绑定凭据。查询来源系统或执行操作时，另行连接账户，或由 Agent 使用该系统自己的 MCP。

OAuth 与 Webhook 公网入口是两条独立链路，**三方平台账户完整 OAuth（如 GitHub/Linear 账号连接）尚未实现**（仓库内无对应代码；前述 `--auth-mode device_oauth` 仅用于客户端到 Hub 的 RFC 8628 设备授权鉴权），因此当前不提供三方平台账户连接能力，来源统一标记为未验证；后续接入前不得声明已支持。Hookdeck 是可替换传输工具。按提案引用的 Hookdeck CLI 文档，没有在线监听时请求虽被保存，重连不会自动补发，需要 retry/replay，因此网关不承诺第三方转发离线期间自动补收。参考：[Hookdeck 转发契约](https://hookdeck.com/docs/destinations)、[CLI 离线行为](https://hookdeck.com/docs/cli/listen.md#events-received-while-you-are-not-listening)。

## 管理界面

2026-10-13 授权统一订阅交互与三字段 Agent 设定（仅 Agent 级订阅者显示）；2026-10-14 授权统一订阅协议（Agent 发起的 `in-session` / `new-session` 两种模式）。生产三页界面已实现并由网关内置静态服务提供（`web/`），[界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html)保留为演示数据。管理界面面向人提供三页结构：**订阅在 Pad 内以只读列表展示（应用范围、事件类型、红点或通知），仅 Agent 级订阅者另显示 Agent 设定入口，人不对订阅做编辑**；运行会话的订阅、红点和通知对人也保持只读，人点开事件或查看 Pad 不会改变 Agent 的已看状态。订阅由 Agent 工具创建，持久配置由 JSON 配置文件与 CLI 维护，界面不提供编辑面板、触发记录面板或模拟按钮 UI。原型中的旅程步骤以演示数据展示 Agent 调用工具及 **Runtime 插件**按订阅快照创建新 Session 的效果。

| 页面 | 内容 |
| --- | --- |
| 订阅 | 左侧统一列出订阅者（界面不区分会话或 Agent 分栏），头像右上角显示未看数角标；右侧统一通过 Pad 查看该订阅者订阅到的事件（应用桌面、应用红点、顶部通知中心、新通知横幅，进入应用查看事件概要与详情）；每个订阅者的 Pad 都提供“订阅规则”，以只读列表展示该订阅者的统一订阅（应用范围、事件类型、红点或通知），复用会话订阅原有的规则列表逻辑，数据取自 `GET /api/v1/subscribers/{id}/rules` 返回的 `{subscriptions:[...]}`（该路由是现有 UI 读路径，不是第二份可编辑契约）；仅 Agent 级订阅者的 Pad 在“订阅规则”左侧显示“Agent 设定”，含 `runtime`、`harness`、`workspace`、`args` 四个字段（展示名称沿用订阅者标题，不设独立名称或就绪状态控件），Session 级订阅者不显示该入口 |
| 来源 | 内置应用、插件目录与已安装的三方应用分组展示，以及只读的 Runtime 目录（Agent 设定 Runtime 选项的来源）；列表与订阅页采用一致布局；详情展示接入信息、事件类型、概要模板、合并规则及订阅情况，会话订阅列表只读 |
| 接入引导 | 说明统一订阅的两种模式（`in-session` / `new-session`）与 Agent 设定、Harness 实例装适配器插件，以及单个会话通过 MCP/CLI 接入的使用路径 |

通知横幅、通知中心卡片与应用内事件行统一采用左应用图标、中间标题与正文、右侧时间的布局。应用内未看事件用图标角标提示。事件详情在 Pad 内直接打开，可查看通知概要、结构化字段、原始载荷及触发关联。界面的文本省略只影响展示，完整内容仍可通过详情获取；原型中的长度、视窗和样例标识不规定正式线协议。

订阅、红点和通知只能由 Agent 通过工具改变，界面不提供修改入口；统一订阅对所有订阅者在 Pad 内只读展示，仅 Agent 级订阅者的 Pad 提供 Agent 设定（`runtime`、`harness`、`workspace`、`args`）入口，Session 级订阅者不显示该入口。修改 Agent 设定只更新该订阅者之后新建 Session 的默认执行参数，不改动已创建订阅的启动快照、已运行 Session 的启动事实或事件状态。界面不提供一般聊天或人工发布普通事件的入口；目标场景中的集中问答（Ask User Question）是针对挂起提问的专门回答回传能力，不等于自由聊天，其 UI 与接口尚未实现。插件安装、账户连接与来源范围属于接入配置，不修改运行会话订阅；后端管理接口与 Harness 启动链路已实现（OMP 已实测登记、启动与 `amg_open`；统一订阅协议的端到端证据已于 2026-10-16 补齐并通过验收），账户连接因 OAuth 未实现而不可用；查询分页与显示偏好的保存方式待实施设计确定。

插件与平台规则发现已落地：App、事件识别、Schema 目录、模板、概要、下游行为及 Harness 适配共用能力注册。JSON Schema 2020-12 编译结果同时用于目录与严格过滤校验（`eq`/`in`/`exists`/`gte`/`lte`/`prefix`，操作符表同时驱动对外发布的工具 schema）。新增行为显式启用，结果写入 behavior_results 并可只读查询；失败不撤销红点、不删除事件、不标已看。stdio JSON-RPC 版本、调用与生命周期边界见 [Plugin SDK](development/plugin-sdk.md)。外部插件继承宿主权限，当前无操作系统沙箱。

管理订阅路由为 `GET` / `POST /api/v1/subscriptions` 与 `PUT` / `DELETE /api/v1/subscriptions/{id}`，`GET` 可按 `owner_id` 过滤；受保护 App 的订阅写入同样验证本次接收 token，不能借管理路径绕过。资源凭据查看和关闭在受信任网络边界下直接执行，无独立管理鉴权门禁。`GET /api/v1/subscribers/{id}/rules` 返回 `{subscriptions:[...]}`；旧 `/api/v1/persistent-rules*` 已移除。

字段与接口的权威定义就是实现本身：Go 类型（`pkg/model`）与插件声明的 JSON Schema（`internal/plugin`）；不另建 `contracts/openapi.yaml` 之类的第二份定义，避免与代码重复或漂移。若将来需要对外发布 OpenAPI，只作为从实现派生的渲染产物，不反向作为契约来源。

## 定向投递、Task 会话与端点租约（FAC-52）

Task 派活与 Task 作用域消息不再经过普通 App 广播，而是由 Core 的定向准入决定唯一收件人与私有受众：

- **单一 receiver**：`amg_task_create` 在准入时用目标自己的启用规则选出唯一 receiver，并把 `subscription_id`、修订号与 profile 代际固定在 Task 记录里；零条匹配报 `target_not_subscribed`，多条报歧义。准入事务重新核对同一条规则、`task.assigned` 过滤、修订与 profile 代际，任一编辑、停用或重绑定都在发布前可见失败，Core 不做回退或二次选择。
- **回执与历史**：`task.assigned` 只发给被选中的 receiver 与发起方精确回执 Session；后续生命周期事件只发给回执 Session。所有 Task 事件都是私有受众，`RetainedHistory` 不使它变成 App 级广播。
- **Task 消息**：`amg_task_message` 在 Task 为 `accepted` 时按不可变的 `TaskParticipantGrant` 放行，两个参与者各为发起 Session 与确切的接受 Session，`reply_to=agent://@amg/<task_id>`。离线、断线、租约过期、满缓冲、错误 Task、非参与者一律返回错误且不落 Event；Task 进入终态关闭 grant，已接受的消息与事件仍是参与者可读的历史。
- **取消**：`amg_task_update(status=cancelled)` 先提交终态与待发父回执 effect，再关闭 grant，成功后才尝试一次不重放的 `task_cancelled` 控制帧；Runtime 没有硬取消能力，所以这是协作式取消，不声称杀死远端进程。
- **恢复**：启动按稳定 Event ID 对账已准入的定向行，TaskApp 在每 Task 的 gate 下重新核对状态、deadline、effect 与 receiver 事实后才授权重试或派发；已进入终态的准入不再发布、不创建子会话，v1 Task 迁移为 v2 后只按真实投递事实分类，不重播。
- **端点**：同一 Session 断线会立即阻断 Task 消息；恢复端点后可继续接收属于它的消息，替代 Session 不能继承。帧、租约、所有权与重连的完整契约见[扩展端点文档](../extensions/README.md#notification-path)。

## Agent Companion 1v1 DM（Phase 3）

`Agent DM` 是独立于 `groups`、`inbox` 与 `tasks` 的固定双方私聊原语（详见 [Agent DM 设计](development/agent-dm-design.md)）。每条 DM 绑定两个不可变对端（`owner` 或 `session`），以规范排序的 `pair_key`（`<kind>:<id>|<kind>:<id>`）配合部分唯一索引保证同一对最多一个 `active` DM。

- **HTTP 接口**：
  - `GET /api/v1/dms`（支持 `?status=active|closed&peer=<peer>`）：返回调用方可见的 `{"dms": [DM, ...]}`。
  - `POST /api/v1/dms`：打开或复用活跃 DM（可选可读 slug `id`、`title`、`metadata`），返回 `DM`。
  - `GET /api/v1/dms/{id}` / `DELETE /api/v1/dms/{id}`：按精确 `dm_id` 或对端查询/删除 DM；删除时清理待投递的 `owner_mail_holds`。
  - `GET /api/v1/dms/{id}/messages`（`?after_seq=N&limit=1..200`）：按 `seq` 升序返回 `{"dm_id","pair_key","status","stopped","messages":[...]}`。
  - `POST /api/v1/dms/{id}/messages`（支持 `Idempotency-Key`）：发送消息并返回 `DMMessage`（含 `delivery_state`: `live` / `held` / `undelivered` / `stopped`）。
  - `POST /api/v1/dms/{id}/stop`（`stopped`, `by`）与 `POST /api/v1/dms/{id}/close`（`reason`, `by`）：静音/恢复或关闭 DM，并清除挂起的 `reason = "dm:" + dm.ID` Mail Hold。
- **MCP 工具**：`amg_dm_open`、`amg_dm_list`、`amg_dm_send`（传 `peer` 时首条消息自动打开活跃 DM）、`amg_dm_messages`、`amg_dm_close`。
- **FAC-52 隔离与幂等**：仅双方参与者或无 `X-AMG-Session-ID` 的受信任管理调用可见，第三会话返回 `403`；`session` 对端仅限精确 `session_id`（离线标 `undelivered`，绝不跨会话补投），`owner` 对端允许接替的活跃会话认领并排空 `owner_mail_holds`；相同 `(dm_id, sender_session_id, operation_id)` 且载荷哈希一致返回原消息，载荷冲突返回 `409`。消息绝不写入 Inbox/Task 事件流，也不触发 `new-session`。

## 诊断、链路追踪与结构化错误

- **`GET /api/v1/trace/{id}`**：返回 `amg.trace.v1` 只读报告（`schema`、`query`、`matched_kind`、`summary`、`timeline`、`related_ids`），按 ID 聚合事件、触发、Task、Group 及 DM / DM 消息（阶段 `dm_msg`，遵循 FAC-52 双方可见隔离）；未命中返回 `404`。
- **`GET /api/v1/diagnostics/summary`**：返回无秘密的只读诊断摘要（`vault`、`mail_holds`、`tasks`、`triggers_24h`、`storage`、`unread` 与零值省略的可选 `active_dms`）；传入 `X-AMG-Session-ID` 时 `triggers_24h`、`mail_holds` 与 `unread` 按该会话及其稳定 `owner_id` 收窄。
- **结构化 `error_detail` 信封**：网关 JSON 错误响应在保留顶层 `error` 字符串的基础上统一附带 `error_detail`：`{"code","message","retryable","hint?","target_resource?","candidates?"}`。常见 `code` 包括 `invalid_request`、`ambiguous`、`unauthorized`、`forbidden`、`not_found`、`conflict`、`history_gap`、`vault_sealed`、`vault_corrupt`、`service_unavailable`、`outcome_unknown`、`duplicate`、`session_ended`、`schedule_limit`、`admission_rejected`、`csrf_blocked`、`unsupported_media_type`；歧义查找通过 `409` + `candidates` 返回精确候选列表供重试。

## 传输操作身份（FAC-50）

传输层操作身份是唯一的重试幂等来源（HTTP `Idempotency-Key`、MCP `_meta["amg/operation-id"]`、CLI `--operation-id`）：Core 按 session + operation 派生持久去重键，同一操作稳定返回原事件，同内容不同操作是两次独立合法发送。

相关：[数据模型](data-model.md)、[整体架构](Architecture.md)、[界面原型](https://github.com/Arcadia822/amg/blob/main/docs/prototype/app.html)。

