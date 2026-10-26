# 客户端离线发件箱（FAC-50）

离线发件箱解决一个具体问题：客户端在网关不可达时仍要发出一条 `amg_send`，并且这条发送在进程重启、响应丢失、凭据轮换之后仍然只有一次真实事件。它是**未确认发送队列**，不是事件存储：Core 仍然是唯一事件权威，队列里的每一条在投递时都只是以同一传输操作身份重放 Core 自己的 `amg_send`。

## 边界

- **只支持 `amg_send`**：`--offline` 对其他工具显式拒绝。离线端不组装事件信封，也不发布原始事件：sender 身份由 Core 在投递时从登记的 Session 派生，`from` 不可伪造，排队 payload 里也没有系统层字段。
- **显式 opt-in**：必须传 `--offline`（或使用 `amg outbox`）。在线发送的行为完全不变，失败绝不静默转入队列。
- **没有后台进程**：只有 `amg outbox flush` 会投递，且每次运行都是用户显式发起的命令。没有 daemon、监视线程或定时重试。
- **单一写入者**：一个队列目录同一时刻只允许一个进程打开（引擎的 `LOCK` 文件 + `flock`）。第二个进程得到 `app state engine locked by another process` 并退出。
- **复用同一存储引擎**：队列使用 FAC-56 的 `internal/storage.FileEngine` / `internal/model.DocumentStore`，一个带格式版本与校验和的文档整体 CAS 提交。不为 outbox 另造 KV、SQLite 或 App 目录约定；队列目录是客户端自有的，与 Core 的 data-dir 分离，各有自己的锁。

## 磁盘布局

```
<outbox-dir>/
  LOCK                 # 进程生命周期锁（flock）
  docs/<encoded>/<encoded>.json   # 单个 queue 文档：{format_version, entries[]}
```

- 目录解析顺序：`--outbox-dir` > `AMG_OUTBOX_DIR` > `~/.amg/outbox`。
- 文档上限 `model.MaxDocBytes` = 1 MiB。入队必须为每条目预留 512 字节的状态转换头寸（attempt 时间、确认事件 id、状态字面量与有界错误文本）：若文档加上头寸会超限，入队被显式拒绝（`outbox queue reached its size limit ... transition headroom`），队列保持原样。这样贴近上限的队列仍能完成首次 flush 的尝试与确认落盘，不会卡在“写不进状态、永远 pending”。
- `amg outbox prune` 删除所有终态条目（`confirmed` 与 `failure`）：已确认的发送在 Core 里已经是真实事件，失败是用户已经看到的决定，两者都可安全移除；它是队列达到上限后的维护入口，不触碰 Core。
- 校验和不匹配、信封版本未知、或文档里的 `format_version` 不是本客户端写入的版本时一律 fail closed：`status` 与 `flush` 都报错退出，绝不把它当作空队列重建。
- 目录与文档中没有任何凭据：bearer token 只在 flush 时从 `--token-file` / `AMG_TOKEN_FILE` 现读。

## 条目形状

| 字段 | 说明 |
| --- | --- |
| `id` | 本地条目 id |
| `operation_id` | 传输操作身份。显式给出则持久化；未给出时客户端在**用户显式创建一个新操作**的这一刻生成一次，之后每次 flush 都复用它。绝不给"无身份的在线结果未知"补造身份。 |
| `session_id` | caller 上下文（`X-AMG-Session-ID`）。flush 从不换 caller，也不代注册。 |
| `tool` / `target` | 固定 `amg_send` 与目标（`inbox.<id>`、`session.<id>`/已登记 Session、`agent.<owner>`） |
| `payload` | 五参数原文文本（作为 JSON 字符串保存），大整数与业务数据逐字保留，投递时按原字节重放 |
| `payload_hash` | `sha256:<hex>`，覆盖**存储并重放的确切字节**（入队前只做外层空白裁剪） |
| `state` | `pending` / `unknown` / `confirmed` / `failure` |
| `enqueued_at` / `first_attempt_at` | 入队时间与首次尝试时间 |
| `confirmed_event_id` / `last_error` | 确认后的 Core 事件 id / 可见错误 |

本地身份与 Core 完全对齐：`(session_id, operation_id)`。同一 session 同一 operation 再次入队时，内容（payload hash）相同则返回原条目（`duplicate: true`，不改状态），内容不同则显式冲突、队列不变；**不同 session 使用同一 `operation_id` 是两个不同操作**，各自入队、各自投递，不会互相吞掉。两次同内容但各自显式入队的发送拥有不同 operation id，就是两次独立发送。

## 状态机与投递顺序

`flush` 只处理 `pending` 与 `unknown`，按入队顺序逐条执行：

1. **先确认尝试记录已经落盘**（本步在首次真正发网络之前；对于已尝试条目状态已是 `unknown`）。
2. **查 Core 准入事实**：`GET /api/v1/operations/receipt`，携带该条目的 session 与 operation 身份。收到则记为 `confirmed` + `event_id`，**不再发送**。回执 `matches > 1` 说明同一身份对应多条准入事件、内容无法被证明，记为显式 `failure`（冲突），不做"确认"。
3. **从未尝试过的条目**：无论入队多久，都仍然可以做第一次发送。时间本身不会把一条排队发送变成 gap。
4. **已尝试且超出网关 retention**：Core 已不持有该事实，记为 `unknown` + `gap: ...`，不重发。
5. **其余情况**：先把 `state=unknown` 与 `first_attempt_at` 提交落盘，再以同一 operation 身份重放 `POST /api/v1/tools/amg_send`。
   - 成功：`confirmed` + Core 返回的事件 id。
   - Core 明确拒绝（HTTP 4xx，例如会话已结束、目标不存在、权限不足）：`failure` + 可见错误。终止，不自动重试；用户可显式再次 flush，但 `failure` 条目不会被处理。
   - 传输失败（连接拒绝、EOF、超时）：`unknown`，并**停止本次运行**（后续条目同样发不出去）。下一次显式 flush 会先查回执。
6. `--limit N` 限制本次处理的条目数；`confirmed` 与 `failure` 永远跳过。

## 与在线发送的区别

- 在线 `amg tool amg_send` 仍然直接调用网关；其结果未知时（例如超时）由调用方以**同一个** `--operation-id` 重试。客户端不会把这个在线结果未知的请求补写进队列。
- `--offline` 的应答是 `delivery: "local-queued"` 与 `state: "pending"`，明确表示网关还没见过这条消息。
- queue 的 `status` 不输出 payload（只输出 hash 与字节数），也不输出任何凭据。

## 操作回执（Core 侧）

`GET /api/v1/operations/receipt` 是通用只读能力，不属于 outbox 私有表：

- 请求：`X-AMG-Session-ID` + `Idempotency-Key`。
- 应答：`found`、`event_id`、`app_id`、`type`、`channel`、`received_at`、`matches`、`retention_seconds`；**没有 payload**。
- 复用与 `amg_send` 相同的去重键派生（session + operation 的 sha256），App 把该键作为自己去重键末段（Inbox 的 `<inbox_id>:` 前缀）时仍能解析；被 App 整体替换的键如实报未找到。
- 授权：Core 对**每一条匹配事件**分别做读取授权（与列表/查询同一判定），只聚合本次请求可读的匹配，并只披露其中最早一条。读取范围在查询执行前解析成 SQL 谓词（与列表读取相同），游标打开期间不再申请数据库连接，因此 SQLite 单连接池不会因逐条授权而饥饿（与通知路径 FAC-22 同一解法）。受保护 App 需要本次请求携带的 App 读 token/scope；未授权与未准入不可区分，知道 operation id 不是跨 Inbox 读权，同一身份落在两个 Inbox 时各自 token 只看到自己那一条（`matches` 不会因另一 Inbox 而增加）。
- 不要求会话仍然 active：已结束的 caller 仍可读到它已经提交的事实；但**新的发送**仍会被 Core 以"会话已结束"拒绝，不会被复活，也不会伪造登记。

## 验收要点

单元与包级测试覆盖：持久跨进程、same-op 冲突、1 MiB 拒绝、损坏与异版本 fail closed、目录锁、状态机（回执确认、首发、retention gap、拒绝终止、传输失败停止、limit）。真实进程验收：

1. 网关停止 → `tool amg_send --offline` 入队（`local-queued`）→ 新进程 `outbox status` 仍为 `pending` → 网关启动 → `outbox flush` → `confirmed`；Core 中该内容只有一个事件、只有一条匹配 trigger。
2. 用丢响应的代理转发 `amg_send`（事件已准入、响应被切断）→ 条目为 `unknown` → 下一次 flush 以回执确认为 `confirmed`，事件数仍为 1。
3. 同内容两次显式入队 → 两个操作、两个事件。
4. 非法 payload 拒绝且队列不变；同目录第二个进程被拒；损坏文档 fail closed；`--session` 已结束时条目为可见 `failure`，再次 flush 不重试；`status` 与队列文件不含 token。
5. 贴近上限（仅因预留头寸而可入队）的队列仍能 flush 并落盘 confirmed；再大一点则入队显式拒绝。
6. 两个 session 用同一 operation id 各自入队、各自投递；跨两个 Inbox 的同一身份在各自 token 下各看到自己的一条。
7. `payload_hash` 与实际重放字节一致（含 `<`、`&`、大整数）；`amg session amg_send --offline ...` 这类错误顶层命令显式拒绝且不写队列。
