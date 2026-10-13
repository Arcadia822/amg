# AMG Plugin SDK 与外部插件开发规范

> **版本**：v1.3 (M4 平台插件规范)  
> **适用范围**：AMG 消息网关平台插件、三方应用接入、下游行为扩展与适配器  
> **核心原则**：标准 JSON Schema 2020-12 唯一权威、编译后子 schema 校验、全信封路径、确定性概要（标题 40 / 正文 120 Unicode 字符，无 LLM）、stdio JSON-RPC 2.0 真实行为与故障隔离、禁用仅影响后续且历史元数据保留。

---

## 1. 架构与能力类型

插件是安装与生命周期管理单元，`internal/plugin.Registry` 实现 `model.Catalog`：

```
amg-gateway ── plugin.Registry (Catalog)
                 ├── 内置：agent_message / webhook
                 ├── 官方：github / linear
                 └── 外部：stdio JSON-RPC 2.0 子进程
                        ├── sentry_app      （提供 App）
                        └── slack_forwarder （无 App，仅下游行为）
```

六大能力：`AppProvider` / `EventSource` / `RuleCatalog` / `SummaryFormatter` / `DownstreamAction` / `HarnessAdapter`。一个插件可组合多项，也可不提供 App。

---

## 2. App Schema：唯一权威（强制）

每个 App 必须提供 `model.App.Schema`：标准 JSON Schema 2020-12，作用于完整 Event 信封。

### 2.1 硬性要求
1. **必须显式声明** `"$schema": "https://json-schema.org/draft/2020-12/schema"`；缺失或使用其他方言一律拒绝，不会默认当作 2020-12。
2. 必须是 JSON 对象；`null`、空值、非对象拒绝。
3. 外部插件声明的每个 App 都必须带 Schema；缺失即安装失败。
4. **编译一次、缓存复用**：加载/安装时编译根 schema；字段级校验直接复用编译后的子 schema 节点，目录查询与条件校验都不再编译、也不发起插件 RPC。
5. **原始数据不裁剪**：Schema 只用于校验与目录呈现，事件 `data` 完整保留未声明字段。

### 2.2 目录派生（来自已编译图，非二次解析）
目录直接遍历**编译后的** schema 图（`Ref` 已解析为指针，`Properties`、`AllOf`、`AnyOf`、`OneOf` 均为编译节点），不新增平行的 JSON 解析器：

| 派生项 | 规则 |
| :--- | :--- |
| `Field.Path` | 全信封点分路径：顶层 `type`、载荷 `data.action`、`data.repository.full_name` |
| `Field.Type` | 目录展示用的主类型（非 `null` 的那个） |
| `Field.Types` | **完整** JSON Schema type 列表（如 `["null","string"]`），供 UI 与校验如实呈现可空性 |
| `Field.Enum` | 编译后的 `enum`/`const` 值，保留原始精度（大整数不经过 float64） |
| `App.EventTypes` | 顶层 `type` 字段枚举 |

派生语义：
- `allOf`、`$ref` **及其同级兄弟关键字** → **交集**（全部必须满足）；`$ref` 兄弟不会丢失。
- `oneOf` / `anyOf` → **并集**（至少满足一个分支）；各分支的字段同时进入目录。
- **分支视图**：当并集分支以某个字段（通常是 `type`）的 `const`/单值 `enum` 作为判别式时，额外产出按键值索引的分支目录（`CompiledApp.BranchFields`），供「选定事件类型后再看字段」的 UI 与规则编写使用。
- `items` / `minItems` / `exclusiveMinimum` / `exclusiveMaximum` / `pattern` / `minLength` … 等约束**不在派生层重写**：它们随编译子 schema 一起生效。

### 2.3 明确拒绝（不静默降级）
无法正确表达为平面字段目录的结构**直接报错**，而不是悄悄忽略：

| 结构 | 处理 |
| :--- | :--- |
| `if` / `then` / `else` | 拒绝，提示改用 `oneOf` + 判别式 `type` |
| 嵌套 `oneOf`/`anyOf`（同一字段出现两层并集） | 拒绝，无法平面化 |
| 循环 `$ref`（递归 schema） | 拒绝，字段路径无法有限展开 |
| 非 2020-12 方言 / 缺失 `$schema` / `null` schema / 非对象 | 拒绝 |
| 无任何可订阅属性 | 拒绝 |

> 注：`not`、`const`、数值/字符串/数组约束**不会被忽略**——它们存在于编译子 schema 中并参与校验；根级约束由 `Registry.ValidateEvent` 用根 schema 执行。

---

## 3. 条件校验（`eq` / `in`）

条件项为 `path` / `op` / `value`，`op` 仅 `eq`、`in`。

1. **路径必须已声明**：未在目录中的路径 → 拒绝。不存在 root 缺 `data.` 前缀的平行 fallback。
2. **值由编译子 schema 校验**——不由手写类型判断：
   - 交集条目全部必须通过，并集条目至少一个通过；
   - 类型不符、越界枚举、违反 `items`/`minItems`/数值边界 → 拒绝；
   - nullable 字段仅在 schema 允许 `null` 时接受 `null`；
   - 数值用 `json.Number` 精确比较。
3. **`in`**：非空 JSON 数组，**逐元素**校验。
4. **缺失 vs null**：事件缺字段 → 永不匹配；字段为 `null` → 仅与显式 `null` 匹配。

### 3.1 事件级分支约束
`Registry.ValidateEvent(appID, event)` 用根 schema 校验完整信封，使「选定 `type` 后的分支约束」真正生效；`Registry.Validate(appID, conditions)` 用字段子 schema 校验规则条件。二者共享同一份编译结果。

---

## 4. 规则模板与参数契约

```go
func (r *Registry) ExpandTemplate(
    appID, templateID string,
    parameters map[string]json.RawMessage,
) ([]model.Condition, error)
```

- 参数键即字段路径，且必须是该 App 已声明字段；参数值按对应子 schema 校验。
- **缺参、未知参、类型/枚举不符、未知模板**全部拒绝。
- 条件值中的 `{{字段路径}}` 占位符替换为该参数原始 JSON，替换后整体复校。
- 模板需精确锚定事件类型与关联对象。GitHub：`check_run_failed`、`check_run_failed_at_sha`（含 `head_sha` 参数）、`workflow_run_failed`、`pull_request_opened`、`issue_opened`。Linear：`issue_created`、`issue_started`、`issue_completed`、`comment_created`。

> `amg_validate` 由协调者在 API 层扩展为 `template_id` + `parameters` 与 `conditions` 二选一，成功返回 `conditions`。

---

## 5. 平台枚举的事实边界

只对**平台自有**取值做枚举；工作区自定义取值一律自由字符串：

| App | 字段 | 处理 |
| :--- | :--- | :--- |
| GitHub | `type`、`data.action`、`data.check_run.status/conclusion`、`data.workflow_run.conclusion`、`data.pull_request.state`、`data.issue.state` | 平台枚举（`conclusion`/`status` 真实 nullable） |
| Linear | `type`、`data.action`、`data.type`、`data.data.state.type` | 平台枚举（`backlog/unstarted/started/completed/canceled/triage`） |
| Linear | `data.data.state.name` | **工作区自定义，自由字符串** |

GitHub 显式声明 `data.check_run.head_sha`、`data.workflow_run.head_sha`、`data.pull_request.head.sha`、`data.after`/`before`，使按提交定位（含旧 SHA 条件）可写；数组路径（如 `pull_requests[].number`）当前不支持，需用已声明标量路径表达关联。

---

## 6. 插件清单 `plugin.json`

```json
{
  "id": "sentry",
  "name": "Sentry Error Monitoring",
  "version": "1.0.0",
  "protocol_version": 1,
  "command": "go",
  "args": ["run", "main.go"],
  "env": { "SENTRY_WEBHOOK_SECRET": "secret_abc" },
  "apps": [
    {
      "id": "sentry",
      "name": "Sentry",
      "icon": "sentry.png",
      "schema": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
          "type": { "type": "string", "enum": ["issue.created", "issue.resolved"] },
          "data": {
            "type": "object",
            "properties": {
              "action": { "type": "string", "enum": ["created", "resolved"] },
              "issue": {
                "type": "object",
                "properties": {
                  "id": { "type": "string" },
                  "title": { "type": ["string", "null"] },
                  "level": { "type": ["string", "null"], "enum": ["fatal", "error", "warning", "info", null] }
                }
              }
            }
          }
        }
      }
    }
  ],
  "behaviors": []
}
```

| 字段 | 必填 | 说明 |
| :--- | :--- | :--- |
| `id` / `name` / `version` | 是 | 标识与 SemVer |
| `protocol_version` | 是 | 当前仅 `1`；不匹配拒绝 |
| `command` / `args` | 否 | 外部进程启动方式；缺省为纯声明式插件 |
| `env` | 否 | 追加到子进程环境（与继承环境合并） |
| `apps` | 否 | 无 App 写 `[]`；每个 App 必须带 `schema` |
| `behaviors` | 否 | 下游行为标识符列表 |

App ID 与插件 ID 全局唯一，冲突在安装时拒绝。App 不再重复声明 `fields`/`event_types`——它们由 `schema` 派生。

---

## 7. 外部进程协议：stdio JSON-RPC 2.0

行分隔 JSON-RPC 2.0，stderr 透传日志。

| 方法 | 参数 | 返回 | 时机 |
| :--- | :--- | :--- | :--- |
| `initialize` | `{protocol_version, plugin_id}` | `{protocol_version, plugin_id}` | 启动握手 |
| `apps` | `null` | `[]model.App`（含 `schema`） | 启动时一次性获取并缓存 |
| `recognize` | `{headers, body}` | `{recognized, event?}` | 通用 Webhook 识别 |
| `normalize` | `{app_id, event}` | `{event}` | 概要/去重/合并键加工 |
| `dispatch` | `BehaviorEvent` | `{success, ...}` | 下游行为（真实副作用） |
| `shutdown` | `null` | `{ok:true}` | 优雅退出 |

---

## 8. 下游行为：真实副作用与触发点

1. **真实网络行为**：如 Webhook 转发必须真实发起 HTTP 请求；`httptest.Server` 可捕获作为证据。
2. **缺配置必须报错**：缺少端点（如 `SLACK_WEBHOOK_URL`）返回明确错误，**绝不假报成功**；网络错误、4xx/5xx 如实返回。
3. **执行界限**：单次 `dispatch` 5 秒超时，仅作为执行边界。
4. **故障隔离**：单行为失败不阻断其他行为，不影响原事件落存、红点与已看状态。
5. **触发点**：`subscription_match` 或 `notification`；静默订阅（`notify=false`）在 `subscription_match` 依然派发。

---

## 9. 生命周期与历史保持

| 动作 | 行为 |
| :--- | :--- |
| `Install` | 校验清单、协议版本、App ID 唯一性、每个 App 的 schema；编译并缓存；启动子进程 |
| `SetEnabled(false)` | 终止子进程，停止未来识别与派发；缓存保留 schema 与目录（禁用态） |
| `Uninstall` | 终止并移除插件；保留 App schema 缓存（禁用态），历史事件仍可在 Pad 解析 |

未知 App 与已禁用 App 的 `Normalize` / `Validate` 一律拒绝；历史查询只读不受影响。

---

## 10. 参考实现

- `examples/plugins/sentry_app/`：提供 App 与 2020-12 schema，含 nullable 字段与枚举，无平行 `fields`。
- `examples/plugins/slack_forwarder/`：无 App（`apps: []`）、`behaviors: ["slack_forward"]`，真实 HTTP POST，缺端点显式报错。
