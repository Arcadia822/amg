# AMG Plugin SDK 与外部插件开发规范

> 当前文档描述已实现 SDK。M5 的发布、代订阅和双向 RPC，以及 M7 的定时、生命周期扩展，见 [App ctx 与 Plugin SDK 实施契约](app-context-contract.md)；契约对应的 FAC-20 `9fde702`、FAC-21 `1943ec3`、FAC-31 `0a48dbd`、FAC-32 `abf2517` 均已合入主线。协议切换时同步迁移现有插件，不保留旧兼容路径。

> **版本**：v1.3 (M4 平台插件规范)  
> **适用范围**：AMG 消息网关平台插件、三方应用接入、下游行为扩展与适配器  
> **核心原则**：标准 JSON Schema 2020-12 唯一权威、编译后子 schema 校验、全信封路径、确定性概要（标题 40 / 正文 120 Unicode 字符，无 LLM）、stdio JSON-RPC 2.0 真实行为与故障隔离、禁用仅影响后续且历史元数据保留。

---

## 1. 架构与能力类型

插件是安装与生命周期管理单元，`internal/plugin.Registry` 实现 `model.Catalog`：

```
amg-gateway ── plugin.Registry (Catalog)
                 ├── 内置：inbox / unrecognized（/webhook 入站暂存；退役 agent_message/webhook 只读归档）
                 ├── 官方：github / linear
                 └── 外部：stdio JSON-RPC 2.0 子进程
                        ├── sentry_app      （提供 App）
                        └── slack_forwarder （无 App，仅下游行为）
```

六大基础能力：`AppProvider` / `EventSource` / `RuleCatalog` / `SummaryFormatter` / `DownstreamAction` / `HarnessAdapter`，外加 **`RuntimeProvider`**（执行目标承载）。一个插件可组合多项，也可不提供 App。

### Runtime 注册与会话托管（2026-10-15 已批准实施，通用协议）

插件能力支持 Runtime 声明与注册，供 `new-session-setup.runtime` 指定执行目标。插件通过 manifest（`runtimes[]`）或 RPC 注册可发现的 Runtime 标识及其支持的 Harness 和执行环境约束，也可以不提供 App。Runtime 提供方是独立可选插件，Core 不依赖任一具体 Runtime；现有两个实现是 `examples/plugins/herdr_runtime/` 与 `examples/plugins/tern_runtime/`，二者各自声明自己的 Runtime ID，互不依赖也不改变产品默认配置。Runtime ID 是冻结启动快照的持久身份：跨全部已安装插件保留，停用或卸载都不释放，`internal/plugin` 的注册表因此在安装时拒绝两个插件声明同一 ID，新提供方必须使用自己的命名空间，旧快照不会被改派。设备侧卸载仅使对应目标不可用，不等于卸载或删除插件。

Runtime 插件负责与 AMG 建立连接、报告心跳、接收新会话创建请求并回报真实结果：
1. **在线与心跳**：持续后台探测 `runtime.status`，仅成功报告在线推进最后心跳；心跳仅代表通道存活，绝不充当创建成功回执。
2. **会话创建**：网关经 `runtime.create_session` 下发请求（携带稳定 `request_id`、trigger 标识、解析后的启动快照与必要配置）。Runtime 必须返回真实 `session_ref`、所属 Runtime 以及可用的展示与交互入口 `entry`（`kind: "url"` 或 `kind: "command"`），网关据此记录 `created`；Runtime 明确拒绝记 `rejected`，无法确认结果记 `unknown`。`entry` 只须对本机用户真实可用，不要求直连会话所在主机：远端会话可以是本机客户端的命令（例如本机 Tern 窗口切换到该会话），而只读核对与清理由提供方按自己的引用连接目标主机。Harness 按 trigger 登记后才记 `started`。
3. **排查与未知状态**：若写后断连或通信不确定，记录 `unknown`，重连通过只读 `runtime.request_status` 查询原请求结果，绝不自动重试创建。

网关自身绝不直接启动或运行 Harness，AMG 不承担 runner 职责；本机与远端执行均由已注册的 Runtime 插件承载。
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

## 3. 条件校验与过滤操作符

条件项为 `path` / `op` / `value`，`op` 仅 `eq`、`in`、`exists`、`gte`、`lte`、`prefix`。其他操作符显式拒绝，不按“永不匹配”静默接受。这份操作符表（`internal/model.ConditionOperators`）同时驱动 Core matcher、插件校验与匹配器以及 `amg_subscribe` 对外发布的输入 schema：schema 按字段声明类型给出可满足的操作符与对应 value 形状，不会只在运行时一侧新增操作符。发布的 value 是操作符形状与字段自身类型/枚举的交集（例如 `type` 的 `prefix` 只能是枚举成员，`string|integer` 的 actor id 上 `gte`/`lte` 边界必须是整数）；交集为空的 (字段, 操作符) 组合不发布，因此 `tools/list` 与运行期校验对同一请求给出一致结论。

1. **路径必须已声明**：未在目录中的路径 → 拒绝。不存在 root 缺 `data.` 前缀的平行 fallback。
2. **值由编译子 schema 校验**——不由手写类型判断：
   - 交集条目全部必须通过，并集条目至少一个通过；
   - 类型不符、越界枚举、违反 `items`/`minItems`/数值边界 → 拒绝；
   - nullable 字段仅在 schema 允许 `null` 时接受 `null`；
   - 数值用 `json.Number` 精确比较。
3. **`in`**：非空 JSON 数组，**逐元素**校验。
4. **`exists`**：值必须是 JSON 布尔。字段存在（包括显式 `null`）匹配 `true`，路径缺失匹配 `false`。它是唯一能匹配缺失字段的操作符，其余操作符遇到缺失字段一律不匹配。
5. **`gte` / `lte`**：值必须是 JSON number，并按字段子 schema 校验，所以字段本身必须允许数字且边界值不能越过字段声明的枚举/上下界。字段实际值不是数字则不匹配；比较把两个字面量规范化为符号、有效数字与十进制指数后精确比较，既不转 float64 也不构造有理数，因此 2^53 以上的整数、长小数以及 `1e1000001` 这类超出有理数指数上限的字面量都按数学值比较，不会解析失败、静默漏投或依赖某个特殊指数。
6. **`prefix`**：值必须是 JSON string，并按字段子 schema 校验（字段必须允许字符串）；字段不是字符串则不匹配。
7. **缺失 vs null**：事件缺字段 → 除 `exists false` 外永不匹配；字段为 `null` → 仅与显式 `null` 匹配，`exists` 视为存在。

### 3.1 事件级分支约束
`Registry.ValidateEvent(appID, event)` 用根 schema 校验完整信封，使「选定 `type` 后的分支约束」真正生效；`Registry.Validate(appID, conditions)` 用字段子 schema 校验规则条件。二者共享同一份编译结果。

### 3.2 选定 type 的分支校验
当 schema 用 `oneOf`/`anyOf` 并按判别字段（`CompiledApp.BranchPath`，通常为 `type`）的 `const`/单值 `enum` 分派时：

1. 条件里出现 `type eq "X"` 或 `type in [...]` → 视为**已选定分支集合**。
2. 非判别字段的条件必须在该选中分支集合中**可用**，否则拒绝（例如 `alpha` 分支下使用 `betaField` 被拒）。
3. 值按**选中分支的并集语义**校验：满足任一选中分支的字段 schema 即通过（字段只在部分选中分支存在时，取这些分支的并集）。
4. 后接同一字段但**各分支枚举不同**时，按选中分支的枚举校验（`alpha` 只接受 `mode=x`，`beta` 只接受 `mode=y`）。
5. 未选中的分支字段在未指定 `type` 时按并集接受；未知 `type` 由编译后的 `type` 枚举拒绝。
6. **边界**：union 分支缺少 `type` 判别式 → 编译期明确拒绝（无法作用域划分）。

### 3.3 目录顺序稳定
`Apps()`、每个 App 的 `Fields`（按路径）、`EventTypes`、`Plugins()`（按 id）与插件内 `Apps`/`Behaviors` 均按稳定顺序返回，避免地图随机序造成 UI 每秒重渲染。事件本身的交付顺序不受影响。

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
  "id": "probe",
  "name": "Probe App",
  "version": "1.0.0",
  "protocol_version": 1,
  "command": "go",
  "args": ["run", "main.go"],
  "apps": [
    {
      "id": "probe",
      "name": "Probe",
      "icon": "probe.png",
      "delivery": {
        "modes": ["in-session", "new-session"],
        "default_mode": "in-session",
        "default_notify": false,
        "by_event_type": { "probe.closed": ["in-session"] }
      },
      "schema": {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {
          "type": { "type": "string", "enum": ["probe.opened", "probe.closed"] },
          "data": {
            "type": "object",
            "properties": {
              "action": { "type": "string", "enum": ["opened", "closed"] },
              "subject": { "type": "string" }
            }
          }
        }
      },
      "templates": [
        {
          "id": "probe_opened",
          "title": "Probe opened",
          "parameters": [{ "path": "data.subject", "type": "string", "description": "Subject" }],
          "conditions": [
            { "path": "type", "op": "eq", "value": "probe.opened" },
            { "path": "data.subject", "op": "eq", "value": "{{data.subject}}" }
          ]
        }
      ]
    }
  ],
  "behaviors": [],
  "runtimes": [
    {
      "id": "tern-local",
      "name": "Local Tern",
      "harnesses": ["omp"]
    }
  ]
}
```

| 字段 | 必填 | 说明 |
| :--- | :--- | :--- |
| `id` / `name` / `version` | 是 | 标识与 SemVer |
| `protocol_version` | 是 | 当前仅 `1`；不匹配拒绝 |
| `command` / `args` | 否 | 外部进程启动方式；缺省为纯声明式插件 |
| `env` | 否 | 追加到子进程环境（与继承环境合并） |
| `apps` | 否 | 无 App 写 `[]`；每个 App 必须带 `schema` 与 `delivery`（`modes`、`default_mode`、`default_notify`，可选 `by_event_type` 按事件类型收窄） |
| `apps[].templates` | 否 | 规则模板，参数与条件都按同一份编译 schema 校验 |
| `behaviors` | 否 | 下游行为标识符列表 |
| `runtimes` | 否 | 声明支持的 Runtime 列表（ID、名称、支持的 Harness 及环境约束） |
| `apps[].credentials` | 否 | 该 App 需要的秘密值声明：`{name, env, required, help}`。**值不写进清单**，只声明名称与注入变量 |
| `apps[].settings` | 否 | 该 App 的非秘密配置声明：`{name, env, default, help}`。`default` 随清单分发，因此不得放秘密；必须保密的值声明为 credential |

App ID 与插件 ID 全局唯一，冲突在安装时拒绝。App 不再重复声明 `fields`/`event_types`——它们由 `schema` 派生。`delivery` 必须显式声明：缺声明、未知模式、`default_mode` 不在 `modes`、`by_event_type` 的模式越出 `modes` 或事件类型不在 Schema 派生目录，安装/加载即失败，没有兼容默认。订阅时由 Core 按该声明统一校验，`amg_subscribe` 的工具 schema 也按它收窄可选 `mode`。

声明式插件以清单 `apps` 为准；带 `command` 的进程插件以握手后 `apps` RPC 为准，清单 `apps` 只作握手前的兜底，因此一份 schema 应只维护在一处。Sentry 告警包的 `plugin.json` 用 `//go:embed` 编进插件进程并由 `apps` RPC 原样返回，是“清单即唯一来源”的参考实现。

凭据与设置按 **App** 声明，不按插件：一个值只属于一个 App，只注入给声明该 App 的那个插件进程，管理面、吊销与元数据都以 `(app, name)` 为单位。安装期校验以下情况并拒绝：名称为空或含非法字符、同一 App 内重复、同一插件内 env 名重复、env 名非法、env 用 `AMG_VAULT_` 前缀（主密钥命名空间）、以及 credential/setting 的 env 与清单 `env` 的明文变量重名（否则无法确定谁生效）。

网关的入站边界不验签，也不读任何 App 的签名声明：`POST /webhook` 读取一次原始正文后，剥掉签名、token、secret 一类凭据请求头，再交给已安装插件识别并入库，`source.verified` 一律记为 `false`。插件进程永远看不到签名头，也不自行把来源标为已验证——即使识别结果自报 `verified=true`，网关也会覆盖。**`source.verified` 只是事实字段；是否拉起 new-session 由订阅规则决定**，接入层策略不在这里隐式承担。

---

## 6.1 凭据与设置存储（App vault，A3 / FAC-34 已实现）

| 项 | 契约 |
| :--- | :--- |
| 位置 | 记录文件 `<dataDir>/vault/vault.json`（0600，目录 0700）；主密钥 `<dataDir>/vault.key`（0600） |
| 加密 | AES-256-GCM，每条记录独立 12 字节随机 nonce；每 App 数据密钥 `HKDF-SHA256(master, info="amg/vault/v1/app/"+appID)` |
| 绑定 | AAD 含信封版本、App、名称与种类；密文搬到别的 App、别的名称或改种类都会认证失败 |
| 版本信封 | `{version:1, kdf:"hkdf-sha256", aead:"aes-256-gcm", entries:[{app,name,kind,nonce,ciphertext,rev,updated_at,deleted?}]}`；未知版本拒绝而不是猜测 |
| 并发 | 写入/删除按记录 `rev` compare-and-set，`rev: 0` 表示“尚无值”；不匹配返回 conflict，不覆盖。吊销留下**墓碑记录**（`deleted:true`，保留 rev、清空密文），重建从墓碑 rev 之上继续：持有旧 rev 的陈旧客户端既不能替换也不能吊销后来重建的值（无 ABA） |
| 落盘 | 统一走 `internal/storage.CommitFile`（与 App state 引擎同一实现）：同目录 temp → 写 → 文件 fsync → rename → 父目录 fsync；不写 `.bak`、不自动回退旧备份。rename 前失败 = 普通错误；**已安装但持久性未确认 = 进入 `unknown` 状态**，旧内存视图不再被当作权威 |
| 失败形态 | 状态机 `ready → sealed / unknown / closed`，三者都是 fail-closed 且进程内不可回退（恢复 = 重启并重载已安装文件）：打开时**认证全部密文**后才接受任何记录（错误但长度合法的 key 或任一条被篡改都整库拒绝，绝不先返回别的明文）；解析/版本/认证失败 = sealed，不重建空库、不回退明文；主密钥缺失但存在 vault 数据时明确报错且**绝不新造密钥**；`unknown` = 最后一次写入已落盘但持久性未确认；`closed` = Core 关闭能力并释放密钥。sealed/unknown/closed 时停止所有仍持有已解析值的插件进程 |
| 权限 | 主密钥与记录文件 0600；更宽松时收紧为 0600，无法收紧即 fail-closed |
| 注入 | 只在 spawn 时进入子进程环境：继承环境先剔除 `AMG_VAULT_*` 与清单已声明的变量名，再追加清单 `env`、设置默认值与已解密值。缺 `required` 值时该插件进程不启动并给出明确错误（含 `app/name (ENV)`） |
| 值不下发 | 值不进 JSON-RPC 参数/结果、工具返回、事件信封、URL、日志或插件启动命令行；管理列表只返回元数据 |
| 变更与吊销 | 写入/替换/吊销后先落盘，再停止曾声明该 App 的插件进程；下次调用重新拉起并重新解析环境（不沿用旧值）。**只停插件进程**，不结束 Harness 会话、不改历史事件与订阅 |
| 备份 | 主密钥随数据目录备份：一次备份即可完整恢复，代价是备份本身等价明文凭据，必须按 secret 保管。磁盘删除不保证物理擦除 |

人可见的操作面（都在既有“来源”配置面内，不新增页面）：

```bash
amg vault list APP                               # 元数据：名称/种类/env/是否已保存/rev（已吊销带 tombstone_rev）
printf '%s' "$VALUE" | amg vault put APP NAME    # 值只从 stdin 或 --value-file 读入
amg vault put APP NAME --value-file PATH --rev N # 替换（rev 必须匹配）
amg vault reveal APP NAME                        # 单值显式查看，stdout 只输出该值
amg vault revoke APP NAME --rev N                # 吊销：留墓碑 rev + 停持有进程
```

值**从不**作为参数、环境变量或 URL 传递：参数会出现在进程列表与 shell 历史里。等价的 HTTP 管理面是 `GET /api/v1/apps/{app}/vault`（元数据）、`PUT /api/v1/apps/{app}/vault/{name}`（body `{value, rev}`）、`DELETE …/{name}`（body `{rev}`）、`GET …/{name}/reveal`（单值）。

### 飞书应用一键创建（`amg lark setup`，FAC-452）

`amg lark setup` 在写入前完成平台注册与凭据预检，是 vault 的一条受控写入路径，而不是新的凭据来源：

- 平台注册走 `POST https://accounts.feishu.cn/oauth/v1/app/registration`（`action=begin` → `action=poll`，RFC 8628 device flow）；`--template` 原样作为 `archetype`，平台错误码原样返回。
- 预检顺序固定：`POST /open-apis/auth/v3/tenant_access_token/internal` → `GET /open-apis/bot/v3/info`。预检失败不写任何值。
- 提交顺序为 `app_secret` → `app_id` → `bot_open_id` →（可选）`owner_open_id`，全部经既有 `PUT /api/v1/apps/lark/vault/{name}` 与 compare-and-set `rev`。`app_secret` 与 `app_id` 视为一对；部分失败会列出已写入项，新建的 secret 在 `app_id` 失败时回滚。
- 已有 `lark/app_id` 时默认拒绝，`--replace` 才覆盖；旧应用不会被删除。
- App Secret 只经写入请求体进入网关；stdout、stderr、`--json` 与错误文本都不包含它。`--no-wait` 输出的是短期 `device_code`，不是凭据。

命令、`--json` 字段与错误语义见[飞书渠道 README](../../examples/plugins/channels/lark/README.md#一键创建与-setupfac-452)。


未实现且不得宣称：OS keychain 后端、KMS/HSM、多写/HA、跨机同步、主密钥轮换工具、凭据历史版本、通用平台凭据有效性预检（飞书一键创建是显式例外：写入前做一次 tenant token + `bot/v3/info` 校验）、`amg backup` 自动打包主密钥。当前范围是单机单 Core（data 目录级单写者）。非秘密配置应走 `settings` 默认值或普通 App state，不要当凭据保存。

---

## 7. 外部进程协议：stdio JSON-RPC 2.0

行分隔 JSON-RPC 2.0，stderr 透传日志。

| 方向 | 方法 | 参数 | 返回 | 时机 |
| :--- | :--- | :--- | :--- | :--- |
| host→plugin | `initialize` | `{protocol_version, plugin_id}` | `{protocol_version, capabilities}` | 启动握手；`capabilities.cancel` 表示接受 `ctx.cancel` 通知 |
| host→plugin | `apps` | `null` | `[]model.App`（含 `schema` 与公开 `resources`） | 启动时一次性获取并缓存 |
| host→plugin | `event.read` | `{app_id, event}` | `{}` | Core 成功提交 Agent 的已读状态后，通知声明 `read_receipts` 的来源 App；失败只记录，不撤销读取 |
| host→plugin | `recognize` | `{headers, body}` | `{recognized, event?}` | 通用 Webhook 识别 |
| host→plugin | `normalize` | `{app_id, event}` | `{event}` | 概要/去重/合并键加工；无 capability scope，不能反向发布/订阅 |
| host→plugin | `dispatch` | `BehaviorEvent` | `{}` | 下游行为（真实副作用） |
| host→plugin | `runtime.status` | `{runtime_id}` | `{online, state, detail}` | 运行时健康与心跳探测（后台持续调用，成功报告才推进 `last_heartbeat_at`） |
| host→plugin | `runtime.create_session` | `RuntimeCreateRequest` | `RuntimeCreateResult` | 创建并托管新会话，返回真实 session_ref 与 entry |
| host→plugin | `runtime.request_status` | `{request_id, runtime_id}` | `RuntimeCreateResult` | 查询未知结果创建请求的真实执行状态 |
| host→plugin | `app.tools` | `null` | `{tools: [{app, name, description, input_schema, resource_id?}]}` | 激活时发现外部 App 工具；具体资源权限由 Core 在调用插件前检查 |
| host→plugin | `resource.binding.validate` | `{app_id, resource_id}` | `{}` 或明确错误 | 显式绑定之前的可选 App 只读前置检查；不是事件授权或绑定写入接口 |
| host→plugin | `resource.legacy-isolation` | 见 [SDK 分派定义](../../pkg/plugin/dispatch.go) | 来源 App 的保留结果 | 显式管理操作；经 `App.PreserveLegacyThreads` 执行，未实现时拒绝 |
| host→plugin | `app.tool.call` | `{app_id, scope_id, name, input, caller{session_id, owner_id, operation_id}}` | 工具结果 | 工具调用；`scope_id` 由宿主绑定，插件不能自报 |
| host→plugin | `app.message.send` | `{app_id, scope_id, request: AppSendRequest, caller{session_id, owner_id, operation_id}}` | 平台回执 JSON | 声明 `message_sender` 的 App 承接 `amg_send` 主动外发、回复或卡片更新；具体资源与 `owner_id` 边界由 Core 在派发前校验 |
| host→plugin | `ctx.activate` | `{app_id, scope_id}` | `{}` | Core 绑定 provider 并登记 App 后激活 background scope |
| host→plugin | `ctx.deactivate` | `{app_id, scope_id}` | `{}` | 停用/卸载前撤销 background scope，worker 停止 |
| host→plugin | `ctx.cancel` | `{id}`（通知，自身无 id） | 无 | 宿主放弃等待该请求时通知插件停止工作 |
| plugin→host | `ctx.publish` | `{scope_id, app_id, input: Event, step_id?}` | 已接纳的 `Event` | 以绑定 App 走完整准入（Normalize → 根 Schema → 授权 → Ingest） |
| plugin→host | `ctx.subscribe` | `{scope_id, app_id, input: SubscriptionRequest, step_id?}` | `model.Subscription` | 仅限存活工具 scope；background scope 无 caller，拒绝 |
| plugin→host | `ctx.schedule` | `{scope_id, app_id, input: ScheduleRequest, step_id?}` | `model.ScheduleReceipt` | 登记一条持久调度；工具 scope 只能登记单次 at/in，interval/cron 只属于 background App scope，kind 限制由网关裁决 |
| plugin→host | `ctx.schedule.cancel` | `{scope_id, app_id, input: {id}}` | `{}` | 取消只停未来触发；未知或已取消的 id 以 kind=`schedule_absent` 返回 typed `model.ErrScheduleAbsent` |
| plugin→host | `ctx.state.read` | `{scope_id, app_id, input: {doc}}` | `{revision, payload}` | 单文档读；缺失返回 `revision=0`、`payload=null` |
| plugin→host | `ctx.state.commit` | `{scope_id, app_id, input: {doc, expected, payload}}` | `{revision}` | 单文档 CAS；`expected=0` 创建，冲突返回 typed 错误 |
| plugin→host | `ctx.session.facts` | `{scope_id, app_id, input: {ids}}` | `[]model.SessionFact` | 批量读持久会话事实（FAC-32）；background 与 tool-call scope 都可用，未知 id 不返回任何事实，单次超过 256 个 id 直接拒绝 |
| host→plugin | `shutdown` | `null` | `{}` | 优雅退出 |

双向请求都用 JSON-RPC `id` 配对，两个方向的 id 空间相互独立，同一数值不会互相串扰。`revision`/`expected` 在线上是十进制字符串，避免 JS 精度损失；`app.tool.call` 结果保留 JSON 结构与数字字面量（`json.Number`），超过 2^53 的整数、int64 边界与长小数不会被 float64 舍入；HTTP JSON 响应与 MCP 文本内容中的 JSON 数值一致；文档载荷上限 `MaxDocBytes = 1MiB`，单帧上限 32MiB（与 `runtime.create_session` 的大载荷一致）。响应必须恰有 `result` 或 `error`，缺失 `id` 的 publish/subscribe/commit 不执行也不回成功。提供方须在长时间创建期间保持心跳与原请求状态查询可响应；创建结果不确定时保留原请求，不能用探测超时推断创建失败。

---

## 7.1 App 通用扩展接口与鉴权（唯一权威来自公开包 `pkg/model`）

文档不新建第二套数据或接口权威。第三方插件只 import `github.com/arcadia/amg/pkg/model` 与 `pkg/plugin`，不依赖任何 `internal/` 包；`internal/model` 已整体迁入 `pkg/model`，不存在 alias 或平行类型。依据 `pkg/model` 落地声明：

来源 App 可通过 `pkg/plugin.App.OnEventRead func(context.Context, model.Event) error` 观察 Agent 的已读事实；SDK 的 `apps` 响应据此声明 `read_receipts: true`，插件清单也须声明该字段。Core 通过可选 `model.AppEventReadObserver` 向来源 App 转发，不识别平台协议。普通详情查询、通知注入和清除红点不触发该回调；重复 `amg_open` 可能再次报告相同事件，App 必须幂等处理。回调有独立的 2 秒预算，平台写入应交给 App worker；失败不能改变已提交的 `seen` 或工具结果。

```go
// model.AccessContext 定义标准请求鉴权上下文
type AccessContext struct {
    SessionID   string
    Token       string
    Management  bool
    OperationID string
}
// model.AppAuthorizer 提供可选的受保护 App 通用授权扩展
type AppAuthorizer interface {
    AuthorizeApp(ctx context.Context, req AppAccessRequest) (AppAccessScope, error)
}

// model.AppToolCatalog 允许 App 导出自定义工具定义并统一调用分派
type AppToolCatalog interface {
    AppTools() []AppToolDefinition
    CallAppTool(ctx context.Context, call AppToolCall, args json.RawMessage) (any, error)
}

// AppToolDefinition.App 是该工具的归属 App（JSON 不暴露）；AppToolCall 由目录
// 解析 Name/App，由 Core 绑定 Scope，二者都不来自工具参数。
type AppToolCall struct {
    Name  string
    App   string
    Scope ToolCallScope
}

// 长期 App scope：只发布本 App 事件并读写本 App 命名 document，没有 caller。
type AppContext interface {
    AppID() string
    Publish(context.Context, Event) (Event, error)
    Store() DocumentStore
}

// 短期工具调用 scope：额外绑定真实 caller，可代调用方创建订阅；Release 后失效。
type ToolCallScope interface {
    AppContext
    Caller() CallerRef
    Subscribe(context.Context, SubscriptionRequest) (Subscription, error)
    Release()
}

type CallerRef struct {
    SessionID   string
    OwnerID     string
    OperationID string
}

// Core 实现的范围提供者；Host 只向它索取 scope，不由插件参数构造权限。
type AppScopeProvider interface {
    AppContext(appID string) (AppContext, error)
    ToolCall(ctx context.Context, appID string) (ToolCallScope, error)
}

// model.AppResourceManager 提供受保护资源的管理接口（在受信任的网络边界内直接执行，无管理凭据要求）
type AppResourceManager interface {
    ManageResource(ctx context.Context, app, resourceID, action string) (any, error)
}

// model.AppMessageComposer 允许 App 自定义规范化事件与目标 Channel
type AppMessageComposer interface {
    ComposeMessage(ctx context.Context, app, sender string, req SendRequest) (Event, error)
}

// model.AppTargetResolver 允许根据 target 地址解析归属 App
type AppTargetResolver interface {
    ResolveTargetApp(target string) string
}

// model.RuntimeDirectory 声明网关与插件间运行时的核心查询与创建方法
type RuntimeDirectory interface {
    Runtime(id string) (RuntimeSpec, bool)
    Runtimes() []RuntimeSpec
    CreateRuntimeSession(ctx context.Context, req RuntimeCreateRequest) (RuntimeCreateResult, error)
    RuntimeRequestStatus(ctx context.Context, runtimeID, requestID string) (RuntimeCreateResult, error)
}
```

- 统一错误哨兵：`model.ErrUnauthorized`、`model.ErrForbidden`、`model.ErrHistoryGap`。
- 资源与交付：`model.AppResource` 与 `model.ResourceDelivery` 用于表达公开资源及投递说明；SDK `App.Resources` 随 `apps` 响应保留，发现不含私有凭据。`binding_mode=explicit-owner` 选择 Core 的稳定 owner 绑定政策；省略时保持 App 原有资源政策。插件声明不能为该模式指定或改写 Core 已绑定的 owner。
- 能力声明：`App.Capabilities` 随 `apps` 响应原样进入网关 catalog。进程插件完成 initialize 后，网关以该响应整体替换 manifest 里的 App 声明并重新编译校验，所以能力（例如 `bot_channel` 的 `modes`）必须出现在响应里；只写在 manifest、没进 `apps` 响应的能力对 Core 不存在。
- 授权范围：`App.Protected` 要求有效授权；`App.RetainedHistory` 表达保留历史能力，不能代替读权限。请求与范围字段以 [pkg/model 的 AppAccessRequest / AppAccessScope](https://github.com/Arcadia822/amg/blob/main/pkg/model/model.go) 为准；受限范围没有 channel 时不授予读取权限。
- 状态取值：`RuntimeStatusCreated = "created"`、`RuntimeStatusRejected = "rejected"`、`RuntimeStatusUnknown = "unknown"`。
- 交付错误：`model.RuntimeDeliveryError{Dispatched: bool, Err: error}` 明确区分发送前离线（`Dispatched=false`）与发送后不确定（`Dispatched=true`）。
- **M5 已实现**：`AppContext`（Publish + Store，无 caller）与 `ToolCallScope`（真实 caller + 代建订阅，Release 后失效）由 Core 按目录解析的 App 与登记 Session 绑定；App 工具经 `AppToolCall` 统一分派，订阅写入 `created_by_app`。发布与所有入站路径共用 Normalize、编译根 Schema 校验、发布授权和 Core Ingest；普通 document store 不返回 secret。
- **具体实例与工作线程**（FAC-428）：事件和普通订阅以可选 `resource_id` 标识具体资源；工具声明可用同名元数据固定它实际使用的资源。App scope 只能发布本 App 已声明的资源；普通调用不能通过自填 audience 或 owner 获得该权限。App 工具 scope 可为当前真实 Session 建立 `session_scoped` 精确资源/channel 订阅，普通 Agent 参数与管理订阅不能伪造 App claim。Core 保留终态 claim，使晚到线程消息仍只属于原 Session。稳定 owner 受众、准入事实、retained 授权与 Runtime 调用继续使用原有 Core 管线；不新增 SDK 授权回调或第二条路由 RPC。
- `AppResourceBindingValidator.ValidateResourceBinding` 通过现有插件连接执行一次绑定前置检查；SDK App 可提供同名回调。Core 在取得准入与服务锁之前调用它，之后仍校验当前声明并独立提交唯一绑定。飞书对无实例归属 legacy lane 的阻止与保留例外见[旧线程保留隔离](../../examples/plugins/channels/lark/README.md#旧线程保留隔离)。新版本不再创建无实例归属 lane；检查只读取 App 自有状态，不提交 owner、订阅或平台副作用。此窄能力不建立外部授权回调或另一条事件路由。
- `App.PreserveLegacyThreads` 是独立的显式写操作，宿主仅经可信管理面 `POST /api/v1/apps/{app}/resources/{id}/legacy-isolation` 调用；不得携带 Session 身份或 bearer，也不接受 owner 参数。回调与 wire 参数以 [SDK 实现](../../pkg/plugin/handlers.go)及[分派定义](../../pkg/plugin/dispatch.go)为准。飞书的验证条件、原子保留与拒绝路由语义由[保留操作说明](../../examples/plugins/channels/lark/README.md#旧线程保留隔离)统一维护，不能通过删除旧历史绕过绑定检查。
- **准入与 scope 边界**：App scope 的发布由 Core 掌握身份——Normalize 之前先置为普通 App 来源（`verified=false`，normalizer 的可信判断因此按未验证外部载荷处理，系统 `from` 一律拒绝），Normalize 之后再从真实绑定重新派生并覆盖；normalizer 只允许改 payload/type/summary，改写 App 绑定被拒绝、改写 Source 被覆盖，App 侧永远没有升级为 `agent`/verified 的通道。受信 ingress（webhook/github/linear 识别、受信 Inbox 组合与 agent compose）走 Core 侧自己的入口上下文，其中只有在入口自己完成校验时才保留其来源标签；`/webhook` 不验签，因此该路径一律落 `verified=false`，同一个 App（例如 webhook）经 scope 发布也按普通 App 落 `platform=app`/`verified=false`。声明 `Protected` 的 App 必须在目录侧提供根 Schema 校验能力，缺失时发布 fail closed，授权通过不能替代结构校验；未声明保护的 App 保持原有公共准入，不为其伪造结构错误。`ToolCallScope.Subscribe` 在落库边界与 `Release`/调用 context 取消原子线性化：等待外部 App 授权时不持有 scope guard，最终检查通过后才写入，先结束的 scope 不落任何订阅。下游行为在入站 pipeline 锁释放后由单一批发队列按事件序列执行：每次准入在持锁时登记自己的 turn（队列顺序=流顺序），同一事件的 notify→behavior→runtime 按序，后一事件不越位前一事件未完成的派发，补洞按事件逐条成批而非按类别聚合。非重入发布只等待自己的 turn，不等待后续事件；behavior 用其收到的 dispatch ctx 再次发布时，完成持久准入后登记自己的 turn 并立即返回（排到已排队事件之后），因此既不越过已排队事件也不会等待自身。队列中的 turn 使用独立的派发生命周期上下文（只从调用方 ctx 复制值、不继承其取消，取消由服务生命周期约束），所以发布方可以在返回后立即取消自己的 ctx，不影响已准入 turn 的行为执行与结果落库。`Close` 在 drain pipeline 后等待已登记的派发 turn 与 runtime 投递，然后停止派发 worker。
- **M7 已暴露（2026-10-26）**：`AppContext` 与 `ToolCallScope` 共享 `SchedulerContext`（`Schedule`/`CancelSchedule`，FAC-31 持久调度器；tool-call scope 只登记一次性 at/in，interval/cron 需后台 App scope）、`SessionFacts(ids)`（FAC-32 持久会话事实）、`MatchReceiverRules` / `Deliveries`（本 App 接收规则与真实交付事实）与 `Cleanup(ref)`（Core 铸造、绑定 App+步骤+owner+资源四项的 opaque 凭据）。类型正本为 [pkg/model/app_context.go](https://github.com/Arcadia822/amg/blob/main/pkg/model/app_context.go)，实现为 `internal/core/appcontext_m7.go`；tool-call scope 上每个方法都过 liveness 守卫。stdio 插件 scope（`pkg/plugin`）经 `ctx.schedule` / `ctx.schedule.cancel` 真实转达调度（kind 限制由网关裁决），并经 `ctx.session.facts` 真实转达会话事实批量读（单次最多 256 个 id；background 与 tool-call scope 都可读，tool-call scope `Release` 之后仍按 `ErrToolCallEnded` 拒绝）；其余三项（`MatchReceiverRules` / `Deliveries` / `Cleanup`）传输层没有方法，明确拒绝而不是返回空事实冒充"什么都没发生"。凭据（Credential）不在 ctx 上，由 [保险箱](#61-凭据与设置存储app-vaulta3--fac-34-已实现)（FAC-34）与插件进程环境注入承担。


## 8. 下游行为：真实副作用与触发点

1. **真实网络行为**：如 Webhook 转发必须真实发起 HTTP 请求；`httptest.Server` 可捕获作为证据。
2. **缺配置必须报错**：缺少端点（如 `SLACK_WEBHOOK_URL`）返回明确错误，**绝不假报成功**；网络错误、4xx/5xx 如实返回。
3. **执行界限**：单次 `dispatch` 5 秒超时，仅作为执行边界。界限到期时**停止该插件的坏流**（关闭管道并回收子进程），不等价于静默丢弃——错误如实返回，插件保持已安装并在状态里可见错误，直到重新启用或重装。
4. **故障隔离**：单行为失败不阻断其他行为，不影响原事件落存、红点与已看状态。
5. **触发点**：`subscription_match` 或 `notification`；`behaviors` 只在 `in-session` 订阅上可用（`new-session` 订阅携带 `behaviors` 会被网关拒绝），静默订阅（`enable-notify: false`）在 `subscription_match` 依然派发。

### 8.1 单进程 RPC 与生命周期语义
1. **每代单 reader**：每个进程代际只有一个 stdin/stdout 读泵，帧按类型路由：响应送达登记同一 id 的等待者，插件发起的请求进入独立 handler lane，控制通知按名分发。任何一轮等待都不占用全局槽位。
2. **按 id 配对**：响应必须与等待中的请求 id 一致；已放弃请求的迟到响应被丢弃一次，未知 id 报协议错误，绝不把别人的结果当成自己的。请求未发送等于未发生，完整帧发送后失去响应等于结果未知，二者不可混报。
3. **取消与超时**：等待超时只放弃本次等待并（协商后）发送 `ctx.cancel`，不终止健康进程；写了一半的帧会让该代际停流。插件侧工具调用被 `ctx.cancel` 取消时，其 `ctx` 随之取消。
4. **回调独立 lane**：工具调用受并发上限约束，饱和时异步以 `busy` 拒绝；normalize/recognize/dispatch/runtime 查询与反向请求的回调不受该上限约束，因此工具等待反向发布时占满 lane，回调仍能完成（必要再入）。
5. **scope 生命周期**：工具 scope 在工具返回、调用 ctx 取消或 Session 结束时失效，之后的任何反向请求返回 `scope_expired`；background scope 没有 caller，不能订阅。非法的递归（回调内发布/订阅）结构性不可达，因为回调不获得 capability scope。
6. **启动竞态可见**：启动握手中若发生并发停用/卸载，启动以失败返回，绝不报告“已启动”而留下死管道；生命周期操作在子进程操作期间不持有目录锁。

---

## 9. 生命周期与历史保持

| 动作 | 行为 |
| :--- | :--- |
| `Install` | 校验清单、协议版本、App ID 唯一性、每个 App 的 schema；编译并缓存；启动子进程 |
| `SetEnabled(false)` | 终止子进程，停止未来识别与派发；缓存保留 schema 与目录（禁用态） |
| `Uninstall` | 终止并移除插件；保留 App schema 缓存（禁用态），历史事件仍可在 Pad 解析 |

未知 App 与已禁用 App 的 `Normalize` / `Validate` 一律拒绝；历史查询只读不受影响。
配置加载入口 `Registry.ApplyConfigured(ctx, path, enabled *bool)` 让重复的 `serve --config` 对已安装插件幂等收敛：同一插件 id 且同一 manifest 文件时保持身份与安装状态、不重复派生子进程，恢复的 host 按当前 manifest/env 文件读取变更；不同 manifest 文件声明同一 id 仍显式报错，`Install` 的显式重复拒绝不受影响。

---

## 10. 参考实现
- `examples/plugins/herdr_runtime/`：Runtime 提供方参考实现，manifest `runtimes[]` 声明 `local` / `host-c1` / `box-c1` 及各自支持的 Harness，并实现 `runtime.status`、`runtime.create_session`、`runtime.request_status`；提供方自身的部署与配置说明见该目录的 README。

- `examples/plugins/tern_runtime/`：第二个 Runtime 提供方，按同一 stdio JSON-RPC 协议实现 `runtime.status`、`runtime.create_session`、`runtime.request_status`，manifest 使用独立 ID `tern-local` / `tern-host-c1` / `tern-box-c1` 映射实际的本机 / `host-c1` / `box-c1` 目标；Runtime ID 是冻结快照的持久身份，跨全部已安装插件保留、停用也不释放，故不复用 Herdr 的 ID。其创建回执把 `session_ref` 写作 `tern://<runtime id>/session/amg-<request_id>/block/<native block id>`（权威取值是上面的 Runtime ID 本身），`entry` 对本机与远端同形：本机 Tern 的 `ctl session switch <会话名>`，使一个形状既能打开本机会话也能打开远端会话。提供方自身的部署与配置说明见该目录的 README。该实现正按已批准通用协议实施，真实验收证据待主协调器在完成的 E2E 运行后补齐。

- `examples/plugins/sentry_app/`：可安装的 Sentry issue 告警包。`plugin.json` 是 schema、模板与 delivery 的单一来源（`//go:embed` 进进程并由 `apps` RPC 原样返回）。只认领官方 issue Webhook 的三种状态：`created` → `issue.created`、`unresolved` + `regressed` → `issue.regressed`、`resolved` → `issue.resolved`；其余官方动作返回 `recognized:false` 交给普通 Webhook App。`merge_key` 锚定 Sentry issue id（source 的归并身份），`dedup_key` 锚定投递身份（`Sentry-Delivery`，缺失时退回 `Request-ID`）：同一投递重放幂等，同一 issue 的后续状态变更各是一次新投递、因此各自独立；无投递头的请求不去重。包内 README 说明真实 Sentry 凭据的验收缺口，以及入站验签本就不在网关范围内。
- `examples/plugins/slack_forwarder/`：无 App（`apps: []`）、`behaviors: ["slack_forward"]`，真实 HTTP POST，缺端点显式报错。

- `examples/plugins/vercel_app/`：Vercel 部署信号 App（`deployment.created` / `ready` / `error` / `canceled` / `promoted`，按项目与环境合并当前状态；`promoted` 官方语义为开始承载 production 流量，归入 production 状态）。`plugin.json` 是 App 声明的唯一来源（`apps` RPC 直接透传 manifest 声明）；normalizer 确定性生成概要，去重键取官方 delivery id；每个环境记住当前占用的 deployment，被替代或已判定更旧的 deployment 的后续事件只进历史并在概要保留 `(stale)` 标记，不覆盖更新的当前状态。payload 数字与未知键无损；plugin 协议按行分隔、网关还会再次序列化，因此不承诺 JSON 空白逐字节保留（真正字节透传属 FAC-21 协议范围）。网关入站边界不验签并剥掉签名头，plugin 始终不把 source 标记为 verified。安装与验证说明见该目录 README。

- `slack_forwarder`、`tern_runtime`、`herdr_runtime` 三个示例已迁移到 `pkg/plugin`：slack 通过 `Dispatch` 执行真实 HTTP，tern/herdr 的传输收口到同一 SDK 并保留 provider/journal 与创建串行语义。`sentry_app` 与 `vercel_app` 保留各自的 stdio 传输，两者的 `plugin.json` 都由 `//go:embed` 进进程并由 `apps` RPC 原样返回，网关在握手声明处编译同一份 schema、模板与 delivery。
- 外部 App 工具在激活时发现并由 Registry 维护唯一所有权：工具名冲突时后来的声明被拒绝并记入插件错误，绝不覆盖内置或其他 App 的工具。
