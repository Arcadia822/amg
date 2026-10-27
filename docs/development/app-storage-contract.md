# App 存储（State API）实施契约

> **状态**：Core 拥有存储引擎、通过 ctx 向 App 提供读写、初始简单刷盘且暂不考虑高可用，已由用户明确。下文给出该方向的具体实现契约，精确 document CAS 与迁移接口按 §7 的采用方案实施（属已授权实现范围，按行为验收，未逐接口由用户单独批准）；未完成的功能不得宣称已支持。
> **实现状态（2026-10-27，主线 `9199bc9`）**：FAC-56 已落地（`77916e1`）：`pkg/model.DocumentStore`、`internal/storage` 文件快照引擎（`<DataDir>/appstate`、`appstate/CEILING`）与 `Service.AppStore(appID)` 已合入；ctx（FAC-20 `9fde702`）、插件 SDK（FAC-21 `1943ec3`）与 Task（FAC-33 `9199bc9`）已按本契约经 ctx 读写。FAC-56 对三者的阻塞关系是当时的实施顺序记录，现已按序解除。
> **关联文档**：[App 上下文契约](app-context-contract.md) · [Task 实施契约](task-contract.md)
> **涉及任务**：FAC-56（Core App 存储抽象与原子快照后端）、FAC-20（ctx 状态能力）、FAC-21（插件 SDK）、FAC-33（Task 首个消费方）。FAC-56 属于 M5，先于 ctx 与 Task 的存储能力交付；这一阻塞关系已按实施顺序解除，见上方实现状态。

---

## 1. 所有权与形态选择

配置与数据读写由 Core 抽象，经 ctx 交给 App。**Task 拥有领域内容，Core 拥有持久引擎**：App 只拿到自身命名空间内 document 的读写能力，不接触 SQL、文件路径或引擎句柄，跨进程不传 callback 函数。

| 形态 | 做法 | 结论 |
| :--- | :--- | :--- |
| **A. 每 App 命名 document + CAS 全替换** | `Read` 返回 revision 与原文，`Commit` 按期望 revision 全量替换，调用方读-改-写 | **采用**。原子边界是一份 document，覆盖 Task 单文档提交与设置文档，公开面小且可换引擎 |
| **B. 多 key 事务或 append 日志** | 跨 key 事务，或日志追加加重放取得多条原子与历史 | **暂不**。需要事务协调，或日志压缩与重放，成本远超当前需求；需求出现再评 |

CAS 冲突返回类型化 conflict，是并发正常状态，不是异常路径。

## 2. 调用形态与类型签名

概念签名，不含实现占位代码：

```go
type StorageContext interface {
	Store() DocumentStore
}

type DocumentStore interface {
	Read(context.Context, DocName) (DocRevision, json.RawMessage, error)
	Commit(context.Context, DocName, DocRevision, json.RawMessage) (DocRevision, error)
}
```

- `DocName` 是当前 App 命名空间内的相对文档名。App ID 由宿主按连接与清单绑定，调用方不能自传 app 或路径。
- `DocRevision` 由 Core 指派。`RevisionAbsent` 表示文档不存在，也是初次创建的期望值。
- `Read` 遇到不存在的文档时返回 `RevisionAbsent` 与空 payload，不报错。
- `Commit(doc, expected, new)` 只在当前 revision 等于 `expected` 时全量替换并返回新 revision。不匹配返回类型化 conflict，携带当前 revision。没有无条件写。
- payload 是 `json.RawMessage`，不经浮点转换。secret vault 独立存储和接口，普通 `Read` 永不返回 secret。

### Caller usage

```text
rev, raw := store.Read(ctx, doc)   // 文档布局由 App 决定，例如每任务一份
next := mutate(decode(raw))        // 读-改-写
newRev, err := store.Commit(ctx, doc, rev, next)
// err 为 conflict 时：重读、合并、以新 revision 重试，不盲目重放同一 expected
```

Task 把单个任务的任务记录、待发 effects 与操作记录放进同一 document，一次 `Commit` 原子提交，不靠 Core 理解领域。设置类普通文档走同一 API。

## 3. 线协议与错误形态概念

反向调用与 ctx 其他方法共用 stdio JSON-RPC 2.0 通道。概念方法为 `ctx.state.read` 与 `ctx.state.commit`；精确线字段与错误码随 [App 上下文契约](app-context-contract.md) D1 一并评审。错误形态是稳定 `code` 加 `data`：

| code | 含义 | data |
| :--- | :--- | :--- |
| `state_conflict` | 期望 revision 与当前不符 | `doc`、`expected`、`actual` |
| `state_corrupt` | 持久内容校验或解析失败，failClosed | `doc` |
| `state_unavailable` | 不可写，或上一次提交结果未知 | `doc` |
| `invalid_argument` | 非法文档名、载荷超限或 revision 无效 | `doc` |

取消与超时不撤销已提交写入。

## 4. 持久语义（Core 内部实现约束）

1. **引擎注入**：`DocumentStore` 背后的持久引擎（首版为文件快照）可整体替换，App payload 不动。
2. **独占**：data-dir 归 Core。启动时对 data-dir 取进程与文件独占锁，第二个进程拒绝启动。
3. **提交序列**：写 temp → 写内容 → fileSync → rename → parentDirSync → 返回新 revision。参考 [Magpie `steady.go`（pinned）](https://github.com/yetone/magpie/blob/a3232e3e1199eff783af905c37681eb15ae7dc89/internal/steady/steady.go) 的 temp、write、fileSync、rename 序列；它没有 parentDirSync，本设计显式补上目录同步。
4. **单 writer**：所有提交串行化。不提供跨 document 事务。
5. **cancel 语义**：提交开始前若 context 已取消，则不写入。进入提交序列后不因调用方超时回滚；能完成全部耐久步骤时返回已提交结果，传输中断可能使调用方只观察到 unknown。
6. **失败与 reopen**：temp 写入、fileSync 或 rename 前明确失败时原文档不变。rename 或 parentDirSync 结果无法确认时返回 unknown，停止继续写入，重开引擎后核 revision 与 payload。新 revision 和预期 payload 一致表示已提交；旧 revision 表示未提交；更高 revision 且内容不同表示已有其他提交。不能把所有 I/O 失败都当成未提交继续覆盖。
7. **坏数据 failClosed**：内容校验或解析失败时拒绝服务，不初始化空文档，不自动回退 `.bak`。旧备自动回退可能重放终态（例如已完成任务退回旧状态），只允许人工处置。

## 5. 版本、命名空间、迁移与清理边界

- **命名空间**：`<app 命名空间>/<doc>`，路径永不透出。Core 持久信封带格式版本；App payload 是不透明 `RawMessage`。
- **迁移**：引擎或信封格式升级由 Core 整体迁移信封，不改写 App payload。App 领域 schema 演进由 App 在 payload 内自行版本化。换引擎对 App 透明。
- **清理**：最小接口只有 `Read` 和 `Commit`，没有逐文档删除。App 停用或卸载默认保留持久状态与历史；按命名空间回收是单独、显式授权的运维动作，不自动 TTL GC，不删除在用文档。
- **操作身份**：短期 operation 身份走内部传输上下文，不进工具参数，也不进存储协议参数。存储层不做操作去重，unknown 一律走 reopen 核 revision。

## 6. 故障矩阵

| 故障 | 落盘结果 | 系统行为 |
| :--- | :--- | :--- |
| temp 写入中崩溃 | 原文档不变 | 重启清理 temp 残留，revision 不变，可安全重试 |
| rename 前崩溃或失败 | 原文档不变 | 同上 |
| rename 后、parentDirSync 前崩溃 | 新内容可见但持久性未知 | 重启以实际内容定 revision，调用方 reopen 核对 |
| parentDirSync 失败 | 结果未知 | 返回 unknown，停写该存储，不当未提交继续覆写 |
| 内容损坏或校验失败 | 未知 | failClosed：拒绝读写，不建空文档，不自动回退 `.bak` |
| 主文件坏但 `.bak` 在 | 未知 | 不自动回退（可能重放终态），人工处置 |
| 双进程同 data-dir | 无写入 | 第二个进程拿不到独占锁，拒绝启动 |
| 并发 `Commit` 同 expected | 恰一份成功 | 其余返回 `state_conflict` 与当前 revision，属正常并发 |
| 取消落在提交序列中 | 视阶段而定 | 未开始则无写入；已开始按 unknown 处理 |
| `Read` 不存在的文档 | 无文档 | 返回 `RevisionAbsent`，不报错 |
| `Commit` 用 `RevisionAbsent` 而文档存在 | 无写入 | `state_conflict` |

## 7. 采用方案与备选（不超过两项）

| # | 议题 | 备选 A | 备选 B | 采用方案与依据 | 状态 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **S1** | 存储形态 | 命名 document + `Read`/`Commit` CAS 全替换 | 多 key 事务或 append 日志 | **采用 A**。公开面小、换引擎透明，单 document 原子性够 Task 与设置文档用；B 的事务协调或日志重放当前不值 | 采用方案 |
| **S2** | 引擎与格式迁移责任 | Core 整体迁移持久信封，App payload 不动 | 向 App 暴露迁移钩子 | **采用 A**。换引擎是 Core 抽象的目的；App 钩子会把引擎细节重新泄给 App | 采用方案 |

文件抽象方向（Core 拥有持久引擎、App 只见命名 document、初始简单刷盘、引擎可替换）已经由用户决定，不重复列为待审；S1/S2 是该方向下的采用方案与保留备选，具体接口在已授权范围内按本契约行为验收，不表示用户逐接口批准。

## 8. Issue 职责

- **FAC-56**：实现 Core 持久引擎和按 App 隔离的文档能力，独占锁、文件提交、parentDirSync、fail-closed 与未知结果处理，属于 M5；Linear 中的阻塞关系已随 `77916e1` 合入而解除。普通停用或卸载默认保留数据。
- **FAC-20**：在 ctx 暴露 `StorageContext`，按宿主绑定 App 身份。与 M5 的 Publish、Subscribe 一起完成可用的 App 能力，不再将已明确的存储接口推迟到 M7。已交付（`9fde702`）。
- **FAC-21**：外部 Plugin SDK 与内置 App 暴露同构语义，使用同一 stdio 方法分流；禁止跨进程 callback，禁止透出 SQL 或路径。已交付（`1943ec3`）。
- **FAC-33**：Task 的领域数据通过 ctx 读写，每个任务的状态、effects 和操作记录同 document 原子提交。任务版本与存储文档 revision 分别命名；Task 不创建私有 SQLite，也不直接写状态文件。已交付（`9199bc9`）。

## 9. 验证清单（实现后执行）

- 崩溃或断电注入覆盖 temp 写、fileSync、rename 前后、parentDirSync 前后各阶段，重启后核 revision 与内容同故障矩阵一致。
- 双进程同 data-dir 启动，第二个被拒绝。
- 并发 CAS：恰一份成功，其余 `state_conflict`，无丢失更新。
- 截断与位翻转破坏内容后 failClosed；不初始化空文档；即使 `.bak` 存在也不自动回退。
- 注入 rename 与 dirsync 失败：返回 unknown，之后无覆写；reopen 核 revision 判定正确。
- 取消与超时：提交前取消无写入；提交后取消能经 reopen 判定是否落盘。
- secret 不经普通 `Read` 返回。
- `make check` 覆盖上述边界；`make smoke` 用真实外部插件子进程走读-改-写、冲突重试与恢复。本文不代替功能验收。
