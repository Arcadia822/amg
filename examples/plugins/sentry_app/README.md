# Sentry 告警插件（可安装包）

把 Sentry 的 issue Webhook 转换成 AMG 事件。本目录是一个完整插件包：`plugin.json` 是 App 声明的唯一来源（schema、模板、delivery 都从这里派生），`main.go` 只实现 stdio JSON-RPC 协议与解析，不轮询 Sentry API、不自建监控引擎、不保存任何 Sentry 凭据。

## 安装

```bash
amg plugin install examples/plugins/sentry_app --url http://127.0.0.1:17890
```

插件由 `command: "go"` / `args: ["run", "main.go"]` 启动，物理机需要 Go 工具链；宿主把子进程工作目录设为包目录，`plugin.json` 以 `//go:embed` 编进进程。也可以在 `serve --config` 的 `plugins` 列表里加入本目录（`{"path": "examples/plugins/sentry_app"}`），重复应用是幂等的。

Sentry 侧（人工步骤，本仓库不自动化）：

1. 在 Sentry 组织内创建 Internal Integration，勾选 issue Webhook 订阅（`issue` resource）。
2. Webhook URL 填 `http://<gateway-host>:<port>/webhook`。AMG 复用普通 Webhook 入站，不新增端点。
3. Client Secret 目前不参与任何校验：入站验签是 FAC-35 的范围，网关在识别前就会剥掉 `Sentry-Hook-Signature` 等凭据头。不要为了“先跑起来”把 secret 放进 `plugin.json` 的 `env`。

## 事件格式来源（官方）

格式只依据 Sentry 官方 integration platform 文档，不猜测字段或动作：

- Issue webhook 动作与 substatus：<https://docs.sentry.io/integrations/integration-platform/webhooks/issues>（文档源文件 `getsentry/sentry-docs` 的 `docs/integrations/integration-platform/webhooks/issues.mdx`）。官方动作集合是 `created` / `resolved` / `assigned` / `archived` / `unresolved`；substatus 取值为 `new` / `ongoing` / `escalating` / `regressed` / `archived_until_escalating` / `archived_until_condition_met` / `archived_forever`。
- 通用请求头（`Sentry-Hook-Resource` / `Sentry-Hook-Timestamp` / `Sentry-Hook-Signature` / `Request-ID`）与请求结构：<https://docs.sentry.io/integrations/integration-platform/webhooks>。
- 自托管 Sentry 与 Cloud 共用同一套服务端实现和 integration platform 协议；本插件按同一格式处理，但本轮没有在自托管实例上做过真实验收（见“验收状态”）。

事件 `data` 保存完整原始 Webhook 体，不裁剪；因此过滤路径是 `data.data.issue.*`（`data.` 是 AMG 信封前缀，第二个 `data` 是 Sentry 原始字段）。

## 事件映射

| Sentry action + substatus | AMG type | 说明 |
| :--- | :--- | :--- |
| `created` | `issue.created` | 新 issue |
| `unresolved` + `regressed` | `issue.regressed` | 已解决 issue 再次出现（回归） |
| `resolved` | `issue.resolved` | issue 解决 |
| 其余官方动作（`assigned` / `archived` / 普通 `unresolved`） | 不认领 | 返回 `recognized:false`，事件按普通 Webhook App 入库，不伪造未声明的 type |

`merge_key = sentry:issue:<issue id>`：Sentry 以 fingerprint 把事件归并成 issue，官方 issue 载荷不暴露原始 fingerprint，所以用 issue id 作为这个 source 的稳定归并身份；同一 issue 的解决事件会替换该订阅上一条通知，旧事件仍可读。
`dedup_key = sentry:issue:<issue id>:<action>[:<substatus>][:<lastSeen>]`：同一投递重放得到同一事件（幂等）；新的回归有新的 `lastSeen`，是独立事件。

`source.verified` 恒为 `false`。插件从未验签，也不应声称验过；FAC-35 引入入站验签后由入站层标记。

## 过滤

过滤在 Core 中按 App 声明的 schema 校验，新增操作符类型严格：

| 操作符 | 值 | 语义 |
| :--- | :--- | :--- |
| `eq` / `in` | 任意 JSON / 非空数组 | 原有严格 JSON 类型相等；缺失字段永不匹配 |
| `exists` | `true` / `false` | 字段存在（含 `null`）匹配 `true`，路径缺失匹配 `false` |
| `gte` / `lte` | JSON number | 精确数值比较，不经 float64；字段非数字不匹配 |
| `prefix` | JSON string | 仅字符串前缀匹配 |

示例：

```json
[
  {"path": "type", "op": "in", "value": ["issue.created", "issue.regressed"]},
  {"path": "data.data.issue.project.slug", "op": "eq", "value": "front-end"},
  {"path": "data.data.issue.level", "op": "in", "value": ["fatal", "error"]},
  {"path": "data.data.issue.userCount", "op": "gte", "value": 2},
  {"path": "data.data.issue.title", "op": "prefix", "value": "checkout"}
]
```

模板（`issue_created_watch`、`issue_regressed_watch`、`issue_resolved_track`）按项目 slug 与级别参数化，展开后与手写条件走同一套校验。

默认组合建议：`issue.created` / `issue.regressed` 交给值守 Agent 用 `new-session` 订阅，并配合启动限额（FAC-54 的唤醒次数上限）；`issue.resolved` 只做通知替换，不新开会话。`plugin.json` 的 `delivery` 声明按 FAC-19 上游接口（`modes` / `default_mode` / `default_notify` / `by_event_type`）写出，当前 base 的 `model.App` 还没有该字段，声明会被忽略且不影响任何现有行为；FAC-19 合并后同一份清单自动生效，无需改插件代码。

## 验收状态

已验证（本轮实际执行）：

- `internal/core`、`internal/plugin` 单测：`exists` / `gte` / `lte` / `prefix` 的接受与拒绝、缺失/null 语义、2^53 以上的精确比较、非字符串前缀不匹配。
- 真实网关 + 真实插件进程：`amg plugin install` 后 POST 官方格式 payload，type/merge_key/dedup_key 正确；同一投递重放返回同一事件；回归是新事件；解决替换回归通知且两条事件都可读；`source.verified=false`，签名头未落库。
- `go run ./scripts/smoke.go --scenario plugin.external,session.register,subscription.setup`：`plugin.sentry_install_and_recognize`、`plugin.sentry_schema_governs_conditions`、`plugin.sentry_issue_lifecycle` 通过。

未验证 / 缺口（不得当成通过）：

- 没有真实 Sentry Cloud 或自托管实例的投递与凭据，因此没有真实平台端到端验收；smoke 与单测里的 payload 是按官方文档手写的请求，不是 Sentry 发出的真实投递。
- 入站验签（FAC-35）与凭据保险箱（FAC-34）未实现，所以 `source.verified` 只能是 false，插件也不读取 signature 头。
- `new-session` 是否真的能唤醒值守会话取决于已注册的 Runtime 与启动限额（FAC-19/FAC-31/FAC-54）；本包只声明意图与模板，不伪造会话创建。
