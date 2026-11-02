# AMG Agent Connect 接入契约与规范

本文档定义 AMG 外部 Agent Harness（特别是 Claude Code 等基于 MCP 的宿主）接入网关的架构、契约、命令行接口与操作规范。依据实施合同与统一设计：
1. **真实会话与非侵入配置**：网关与 CLI 绝不扫描本地目录猜解会话文件，绝不自造随机 UUID 冒充真实会话；接入配置生成独立文件，绝不修改用户全局配置（如 `~/.claude.json`），绝不自动授权高危工具。
2. **只读核验与防覆盖保护**：已有会话严格只读比对原有绑定与生命周期状态（`active` vs `ended`），不覆盖已有记录；已存在且内容不一致的配置文件显式拒绝并失败，不覆盖用户配置。
3. **结构化报告与明确未决项**：配置生成不等于宿主已加载或已授权；报告明确列出阶段、缺失条件（`Missing`）及可执行下一步（`NextSteps`），保持状态为 `setup-prepared`，不把配置生成伪称为模型调用已验收。
4. **stdio 保真与操作去重**：stdio MCP 网关桥接使用 `json.RawMessage` 保持响应原文完整无损，避免 64 位大整数在 `float64` 转换中精度丢失；重试去重严格由传输层 `Idempotency-Key` / MCP `_meta["amg/operation-id"]` 承载，绝不伪造随机 key，两次同内容发送视为独立合法操作。
5. **远端地址即接入**：`AMG_URL` / `--url` 是 CLI、MCP 桥接、Harness 扩展与 setup 共用的唯一入口地址；指向 Hub 时无需邀请码、登录或加入流程。网关兼容性以 `GET /api/v1/hello` 兼容性探测确认，不以 SSH 或 TCP 可连替代；该探测不是身份认证，只能说明对端是协议兼容的 AMG 网关，不证明服务身份可信。

---

## 一、命令行接口：`amg connect`

`amg connect` 是为外部 Agent Harness 生成独立配置并完成会话前置核对的标准组合命令。

### 1. 命令用法

```sh
amg connect \
  --harness <harness-name> \
  --session <real-session-id> \
  --workspace <workspace-path> \
  --url <gateway-url> \
  --output <config-file-path> \
  [--token-file <token-file-path>]
```

### 2. 参数说明

| 参数 | 类型 | 必填 | 默认值 / 来源 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `--harness` | string | 是 | `AMG_HARNESS` | 宿主名称，如 `claude-code` |
| `--session` | string | 是 | `AMG_SESSION_ID` | 宿主权威会话 ID（Claude Code 须为合法 UUID）；严禁自造或猜解 |
| `--workspace` | string | 是 | `AMG_WORKSPACE` | 会话对应的工作目录，自动规范化为绝对路径 |
| `--url` | string | 否 | `AMG_URL` 或 `http://127.0.0.1:17890` | AMG 网关 HTTP 地址；可省略 `http://`，按 `http` 补全 |
| `--output` | string | 是 | 无 | 独立生成的 MCP 配置文件输出路径（如 `.claude/amg-mcp.json`） |
| `--token-file` | string | 否 | `AMG_TOKEN_FILE` | 包含 Bearer Token 的私有凭据文件路径（权限须为 `0600`） |

地址规范化：`--url` / `AMG_URL` 只接受 `http` / `https`，主机部分必填；省略 scheme 时按 `http://` 补全（`amg serve` 启动日志打印的是 `host:port` 形式，可直接复制）。URL 中不接受 userinfo 凭据、查询串或片段：凭据只走私有 token 文件，避免进入命令行、日志或错误文本。拒绝时错误与报告只给出解析后的 host 或 `[redacted-url]`，不回显原始输入；`url.Parse` 的嵌套错误也不透传，userinfo、查询串与非法转义都不会进入 stdout/stderr。

---

## 二、执行阶段与安全边界

`amg connect` 严格按以下阶段顺序执行，任何阶段失败均返回结构化失败报告并指出具体原因：

```text
[地址规范化] ──► [网关兼容性探测] ──► [会话核验/登记] ──► [工具发现与只读探测] ──► [独立配置生成] ──► [结构化报告]
```

### 1. 网关兼容性探测（Gateway Compatibility Probe）
- 先向目标地址发送 `GET /api/v1/hello`，要求返回 `name = "amg"` 且 `protocol` 与本机 `plugin.SupportedProtocolVersion` 一致；`mode`、`trusted_network` 原样记入报告。这是兼容性探测，不是身份认证：`hello` 可被任意服务模仿，探测通过不能作为服务身份或可信度的证明。
- 探测使用独立的 10s 超时：TCP 可连但 HTTP 不响应的地址必须快速失败，不能以 SSH 成功或端口开放冒充网关可达。
- 非 200、非 AMG 服务、协议不一致或文档无效都返回 stage `connection` 错误，并在 `missing` 中列出缺失的兼容网关（只含解析后的 host 或 `[redacted-url]`，不回显原始 URL）；**在探测通过前不登记会话、不写配置**。
- 紧接着通过 `GET /api/v1/subscribers` 确认管理面可达；未运行或网络不可达时同样在 `next_steps` 中建议启动 `amg serve` 或核对 `--url`。

### 2. 会话核验或最小登记（Session Verification / Minimal Registration）
- **已有会话只读核验**：
  - 检查网关已登记的订阅者列表：若存在与 `--session` 相同的记录：
    - 若 `kind != "session"`：拒绝（不可将 agent 当作 session）。
    - 若 `status == "ended"`：**拒绝**。AMG 遵循 ended 不可复活规则，已结束的会话不可重新连接或复用。
    - 若已有 `harness` 或 `workspace` 与当前输入冲突：显式报错拒绝。
    - 若一切匹配：绑定状态记为 `verified (existing <harness> session bound to <workspace>)`。**绝不**重新向网关发送覆盖请求，严格只读核验。不凭输入参数声称证明宿主真实，保持 `setup-prepared`。
- **新会话最小登记**：
  - 若网关无该会话记录，以传入的权威 ID、Harness 与规范化 Workspace 构造 `model.Subscriber`，向网关 `POST /api/v1/sessions` 登记。
  - 绑定状态记为 `registered (new <harness> session bound to <workspace>)`。

### 3. 工具发现与必需工具核验（Tool Discovery）
- 从网关拉取 `GET /api/v1/tool-schemas`。
- 解析网关公开发布的工具定义。若定义为空、解码失败或未包含必需的 `amg_apps`，显式失败退出并保留缺失原因，不能作为成功。

### 4. 只读探测（Read-Only Probe）
- 携带当前会话身份 `X-AMG-Session-ID: <session>` 和可选凭据，向网关发送只读探测请求 `POST /api/v1/tools/amg_apps`（请求体 `{}`）。
- 验证会话在网关的工具调用通路畅通且无副作用。若探测失败，记录失败原因至 `QueryProbe`，保留 `Missing` 与 `NextSteps` 并显式返回失败，不继续生成配置文件，不覆盖前序缺项。

### 5. 独立配置文件生成（Standalone Configuration Generation）

生成包含 `mcpServers` 的独立 JSON 配置。例如 Claude Code 格式：

```json
{
  "mcpServers": {
    "amg": {
      "command": "/absolute/path/to/amg",
      "args": [
        "mcp",
        "--url",
        "http://127.0.0.1:17890",
        "--session",
        "<session-id>"
      ]
    }
  }
}
```

若配置了 `--token-file`，`args` 中自动追加 `--token-file <abs-path>`；`--url` 使用规范化后的地址，远端 Hub 即写远端地址。

- `command` 取自当前 `amg` 真实可执行路径；若获取失败则明确报错，绝不 fallback 伪装 `"amg"`。
- **原子创建与防覆盖保护规则（O_EXCL）**：
  - 使用 `O_WRONLY|O_CREATE|O_EXCL` 原子创建目标文件，避免 ReadFile 与 WriteFile 之间的 TOCTOU 竞态。
  - 若目标文件已存在（`EEXIST`）：
    - 只读比对已有文件内容与拟生成内容：若配置完全一致，幂等保留，不重写文件。
    - 若已有文件内容不一致：**显式失败并退出**，绝不覆盖已有文件！报错提示用户核对或选择新的输出文件。

### 6. 结构化报告输出（Structured Report）
`amg connect` 向 stdout 输出结构化 JSON 报告（`ConnectReport`），终态保留所有前序未决缺失项。

## 三、结构化报告契约（`ConnectReport`）

```json
{
  "session_id": "01a134a8-6e27-7bdc-925b-49f0e9ad894c",
  "gateway_url": "http://100.90.73.69:17890",
  "gateway": {
    "name": "amg",
    "version": "v0.0.0-20261026",
    "protocol": "1",
    "mode": "hub",
    "trusted_network": "WARNING: AMG is running without authentication on a non-loopback interface. It must only be accessible over a trusted network boundary (e.g. Tailscale or private LAN)."
  },
  "binding": "registered (new claude-code session bound to /Users/arcadia/workspace)",
  "transport": "stdio MCP (pull-based query)",
  "tools": [
    "amg_apps",
    "amg_app",
    "amg_open",
    "amg_send",
    "amg_notifications",
    "amg_clear",
    "amg_wait",
    "amg_subscribe",
    "amg_subscriptions",
    "amg_unsubscribe",
    "amg_validate",
    "amg_runtimes"
  ],
  "query_probe": "ok (amg_apps read-only probe succeeded)",
  "weak_hint": "none (stdio MCP has no host turn context hook; query via amg_apps)",
  "notification": "subscription: available via amg_subscribe; host listener: none (stdio transport has no reverse push); end-to-end: unverified",
  "missing": [
    "host session has not yet loaded the generated MCP configuration",
    "tool permissions not yet granted by user (run with recommended --allowedTools)",
    "end-to-end tool call from within host session not yet verified (setup-prepared)"
  ],
  "next_steps": [
    "claude --mcp-config .claude/amg-mcp.json --resume 01a134a8-6e27-7bdc-925b-49f0e9ad894c --allowedTools mcp__amg__amg_apps",
    "in Claude Code session, call tool amg_apps to verify end-to-end gateway connectivity",
    "verify host session ID, AMG registration ID, and MCP config ID are identical"
  ],
  "warnings": [
    "gateway runs in hub mode: this client registers an existing Harness session and exchanges messages only; the hub never executes commands on this machine",
    "gateway listens without authentication beyond loopback; expose it only on a trusted network boundary (e.g. Tailscale or a private LAN)"
  ]
}
```

### 字段权威语义

1. **`gateway_url`**：本次实际使用的规范化基地址；所有请求与生成的 MCP 配置都以它为基准，不把 `host:port` 原样透传到下游。
2. **`gateway`**：网关 `GET /api/v1/hello` 返回的兼容性事实（不是身份认证）。`mode` 为 `local` 或 `hub`；`trusted_network` 是网关对自己监听边界的说明，客户端不得静默丢弃。
3. **`binding`**：会话在网关的绑定状态，分为 `verified (existing ...)` 或 `registered (new ...)`。失败时标明失败阶段。
4. **`transport`**：明确说明通用 stdio MCP 是拉取式查询传输（pull-based query），不虚构双向流式。
5. **`weak_hint`**：由于通用 stdio MCP 宿主（如 Claude Code）在标准 MCP 传输中未暴露普通轮次的 context 拦截钩子，如实报告 `none`，明确指示模型通过 `amg_apps` 主动查询，不虚标轻提醒支持。
6. **`notification`**：分开描述各维度：订阅可通过 `amg_subscribe` 创建；宿主监听为 `none`（stdio 协议不支持服务端无请求反向推送）；端到端实测标记为 `unverified`。
7. **`missing`**：明确当前尚未满足的前提条件：
   - 配置文件已生成但宿主尚未加载；
   - 遵循最小权限原则，未自动修改全局配置授权工具，需用户通过 `--allowedTools` 或交互确认授权；
   - 尚未在真实宿主内完成模型发起的端到端工具调用（状态保持 `setup-prepared`）。
8. **`next_steps`**：提供加载该独立配置、授权最小必需工具（`mcp__amg__amg_apps`）并**恢复同一已核验真实会话**（优先 `--resume`，不建议 `--session-id` 造 ID）的可执行命令，路径与会话经安全 shell quoting。
9. **`warnings`**：网关自身部署事实的告警，至少覆盖 Hub 模式（无反向执行）与非 loopback 且无鉴权（只能依赖受信网络）。告警存在不代表接入失败，但不得假装不存在。
---

## 四、stdio MCP 桥接与保真契约

`amg mcp` 是由宿主子进程启动的 stdio MCP 服务。

### 1. 启动会话核验与充分上下文
- 必须携带 `--session <ID>` 或通过环境变量 `AMG_SESSION_ID` 传入。**严禁生成随机 UUID**。
- 启动时自动向网关 `GET /api/v1/subscribers` 核对会话：
  - 若会话已存在：核验状态（已结束则直接报错退出）、Harness 及 Workspace。
  - 若会话不存在：要求传入真实上下文（`--harness` / `AMG_HARNESS` 及 `--workspace` / `AMG_WORKSPACE`）方可向网关完成最小登记；若上下文不足则拒绝启动，避免创建无归属的孤儿会话。

### 2. stdio 原文结果保真（RawMessage Fidelity）
- 在 MCP 工具调用闭包中，网关返回的 HTTP 响应体以 `json.RawMessage` 直接封装并交付 MCP SDK：
  ```go
  server, err := api.NewMCPFromDefinitions(definitions, func(ctx context.Context, req *mcp.CallToolRequest, name string, args json.RawMessage) (any, error) {
      b, e := call("POST", "/api/v1/tools/"+name, args, extraHeaders)
      if e != nil {
          return nil, e
      }
      return json.RawMessage(b), nil
  })
  ```
- **核心保障**：避免中间解构成 Go `any`（`map[string]any` / `float64`）后再重新序列化，确保大于 $2^{53}$ 的 64 位大整数 ID、空值 `null`、布尔值及原始键顺序原样无损传递给模型。

### 3. 操作身份与重试幂等（Operation Identity & Deduplication）
- **传输层承载**：
  - HTTP 协议头：`Idempotency-Key`。
  - MCP SDK 协议：客户端在 `CallToolParams.Meta` 中传递 `req.Params.Meta["amg/operation-id"]`（字符串）。
  - CLI 传输参数：`amg tool <name> --operation-id <ID>`（作为 CLI 传输参数，绝不进入 tool 五入参）。
- **常驻 Bridge 约束**：
  - `amg mcp` 显式拒绝 `--operation-id` 命令行参数及全局固定操作身份；常驻 bridge 绝不允许固定操作身份导致后续独立调用被全局去重。
  - 每次工具调用只从该调用的 `_meta["amg/operation-id"]` 提取操作身份。
  - 若 `amg/operation-id` 存在但不是合法非空字符串（如传入数字、对象或空串），显式拒绝该工具调用。
  - 若 transport header（`Idempotency-Key`）与 `_meta` 同时存在且不一致，显式拒绝冲突。
- **去重语义**：
  - stdio bridge 收到合法的 `_meta["amg/operation-id"]` 时，将其转换为网关 HTTP 请求的 `Idempotency-Key` 标头。
  - **缺 meta 不伪造 key**：若请求未携带操作身份，绝不在本地生成随机 key 伪装重试幂等。
  - **同内容独立性**：两次内容相同但未携带相同操作 ID 的发送请求，网关视为两次独立合法的业务发送，绝不会因内容哈希去重吞掉用户的真实消息。
---

## 五、Claude Code 真实宿主接入操作手册

### 步骤 1：生成配置
在项目根目录下执行 `amg connect`，指定已运行的网关和 Claude 会话 ID（需为 UUID 格式）：
```sh
amg connect \
  --harness claude-code \
  --session 01a134a8-6e27-7bdc-925b-49f0e9ad894c \
  --workspace "$(pwd)" \
  --url http://127.0.0.1:17890 \
  --output .claude/amg-mcp.json
```

### 步骤 2：恢复同一会话启动 Claude Code
执行报告中 `next_steps` 给出的权威命令（采用 `mcp__amg__<tool>` 格式及最小权限）：
```sh
claude --mcp-config .claude/amg-mcp.json \
       --resume 01a134a8-6e27-7bdc-925b-49f0e9ad894c \
       --allowedTools mcp__amg__amg_apps
```
### 步骤 3：验证端到端工具通路
在交互或 print 会话中向 Claude 下达指令：
```text
请调用 amg_apps 工具查看当前未读消息与可用应用。
```
核对返回的 JSON 结果，比对宿主权威会话 ID、网关登记会话 ID 与 MCP 配置 ID 三者严格相等，完成接入验收。

---

## 六、`amg setup` / `amg unsetup` / `amg config mcp show`

`amg connect` 是**单会话**接入：它核对一次真实会话并生成一份独立配置文件，从不写用户全局配置。`amg setup` 是**宿主级**安装：它把 AMG 写进宿主自己的配置扩展点，并在 AMG 自己的状态目录里记录写了什么，使 `amg unsetup` 能只撤销 AMG 写的那部分。两者并存，互不替代。

### 1. 命令

```sh
amg setup <harness> [--dry-run] [--json] \
  [--config-root PATH] [--state-dir PATH] [--url URL] [--token-file PATH] [--extension-source DIR]
amg unsetup <harness> [--dry-run] [--json] [--config-root PATH] [--state-dir PATH]
amg config mcp show --host <harness> [--json] [--url URL] [--config-root PATH]
```

| 参数 | 默认 | 说明 |
| :--- | :--- | :--- |
| `--dry-run` | 关 | 只报告计划，不写任何文件，也不产生 ownership record。 |
| `--json` | 关 | 在 stdout 输出稳定 JSON（`schema: amg.setup.v1`）。 |
| `--config-root` | `claude-code`：`CLAUDE_CONFIG_DIR` 或 `$HOME`；`codex`：`CODEX_HOME` 或 `$HOME/.codex`；`omp`/`pi`：`$HOME` | 宿主配置根，必须与该宿主真正读取配置的目录一致。真实机器用默认值；隔离验证显式指定，绝不改真实 HOME 配置。 |
| `--state-dir` | `$AMG_SETUP_STATE_DIR` 或 `~/.amg/setup` | AMG 自己的状态目录：`records/`（ownership）、`intents/`（写入意图）、`backups/` 与 `writer.lock`（AMG 进程互斥锁）。只存安装事实，不存网关或 App 业务数据。 |
| `--url` | `AMG_URL`、持久连接、loopback 默认值，按顺序取值 | 写进安装配置的网关地址。 |
| `--token-file` | `AMG_TOKEN_FILE`，或同一网关的持久凭据引用 | 只写**文件路径引用**，token 明文永不进入配置。 |
| `--extension-source` | 发行版内嵌副本，或二进制旁的 `extensions/` | 开发覆盖用的扩展源目录；显式指定的目录不完整时直接失败，不回退到其它目录或内嵌副本。 |

`amg mcp` 新增 `--session-env NAME`：从宿主导出的环境变量读取权威会话 ID（Claude Code 为 `CLAUDE_CODE_SESSION_ID`）。显式传入该参数时它是权威来源，覆盖继承的 `AMG_SESSION_ID` 与显式 `--session`；变量为空时显式失败，绝不回退到其他来源，也绝不生成随机 ID。安装出的配置因此不含任何一次性的会话 ID。

### 2. 四个宿主的真实写入点

| 宿主 | 注册表 setup 自主度 | 写入点 | 形态 |
| :--- | :--- | :--- | :--- |
| `claude-code` | guided | `<config-root>/.claude.json` 的 `mcpServers.amg`；Claude 实际配置目录的 `skills/amg-runtime/SKILL.md` | 单成员手术式 JSON 编辑；skill 为整文件 owned |
| `omp` | automatic | `<config-root>/.omp/agent/extensions/amg/` 和 `<config-root>/.omp/agent/skills/amg/SKILL.md` | 扩展包包含 `package.json`、`index.ts`、`lib/omp/index.ts`、`lib/shared/*.ts`；skill 通过宿主原生用户技能目录发现 |
| `pi` | guided | `<config-root>/.pi/agent/extensions/amg/` | 扩展包：`package.json`（`pi.extensions`）、`index.ts`、`lib/pi/index.ts`、`lib/shared/*.ts` |
| `codex` | guided | `<config-root>/config.toml` 的受管块、`hooks.json` 的 `SessionStart` 数组项、`<config-root>/amg/` 下的 bridge/hook/skill | 文本块按起止标记删除；hooks 数组项按 canonical digest 识别，只增删自己的一项，保留其它 hook 与整份文件排版 |
| `dsh` / `cursor` / `hermes` / `openclaw` | manual | 不写 | 只输出可执行的人工步骤 |

Claude 的技能目录默认是 `$HOME/.claude/skills/`；选择 `CLAUDE_CONFIG_DIR` 时直接使用该目录下的 `skills/`，不重复嵌套 `.claude/`。

`omp` 与 `pi` 的 `index.ts` 由 AMG 生成：它 `||=` 设置 `AMG_URL`（与 `AMG_TOKEN_FILE`，若给了 `--token-file`），再 `export { default } from "./lib/<host>/index.ts"` 转发到原样复制的发行版扩展。`lib/shared/*.ts` 复制除 `*.test.ts` 之外的全部模块，`endpoint.ts` → `sse.ts` 这类二级依赖不会遗漏。生成物与发行版扩展分开，因此宿主 SDK 升级后重新 `amg setup` 只会替换被记录的整文件。

### 3. 写入纪律

1. **先备份，后写入**：任何已存在文件在修改前复制到 `<state-dir>/backups/<harness>-<name>-<nanos>.bak`（`0600`）。备份永不自动还原，也永不覆盖其它备份。
2. **记录具体 owned 事实**：`<state-dir>/records/<harness>.json` 记录每个文件的 `kind`、`file_created`、`created_containers`、`config_root`、`root_identity`（配置根解析后的真实目录 dev/inode），每个文件条目还记录 `identity`（AMG 提交时核对过的文件 dev/inode），每条 owned entry 记录 `pointer` 与对应 sha256。JSON 成员按 **canonical JSON**（紧凑重编码后的语义值）计算，宿主或用户重新排版不算 drift；整文件按文件自身字节计算。
3. **原子写与提交前自检**：同目录临时文件 + `fsync`；`rename` 之前重读目标，只有仍等于本次编辑所依据的字节时才覆盖（新建文件则要求目标仍不存在）。不匹配时用最新字节重算一次并重试；第二次仍不匹配 → `conflict`，保留对方字节，`exit 3`。`setup`/`unsetup` 全程持有 `<state-dir>/writer.lock` 的 `flock`，AMG 自己的进程彼此串行；**ownership record 与 write intent 都在拿到锁之后才读取**，等待过锁的进程不会拿旧快照覆盖对方记录。
   提交结果只有三种，且只有第一种能产生 ownership：`installed`（本步的临时文件被 rename 进目标，且 rename 后目标仍是该文件身份）、`notWritten`（AMG 没有改动目标：检查被拒，或目标已持有想要的内容——可能来自他人）、`unknown`（rename 已发出但无法核实目标仍是本步暂存的文件）。
   诚实限制：`rename(2)` 不提供 compare-and-swap，最终读取到 `rename` 之间的微秒窗口对**非协作的外部编辑器**无法完全消除；state 目录不是事务日志，任何情况下都不承诺回滚，只承诺检测到的冲突不覆盖对方内容。
4. **只动自己写的字节**：JSON 编辑按字节区间插入/替换/删除成员，不重新序列化整份文件；路径含空格时同样成立；文档以空白开头时保留其真实根对象偏移。
5. **并行改动显式冲突**：目标 entry 已存在且内容不同、且不在 ownership 记录里 → `conflict`，保留原样，`exit 3`。卸载共享 JSON/TOML 时逐项校验 AMG 区域的 digest；宿主原子重写周围配置不会阻止移除未变的 AMG 条目。AMG 条目自身已变则保留并报冲突，record 留供重试。没有 record 或可核实 intent 的外来相同内容不被接管。
6. **不越权**：删除整文件还必须证明它由 AMG 创建、文件身份未变且已空。被宿主替换的共享文件保留，只移除校验通过的 AMG 条目；他人新增的成员、文件与容器保留。
7. **幂等**：重复 `setup` 报 `unchanged`，不改写文件（mtime 不变）；重复 `unsetup` 在 record 已删除后报 `noop`。
8. **先证明可记录、再改目标，且只认亲自写下的文件身份**：写入顺序是「同目录临时文件 + `fsync` → 在 rename 前把该临时文件的 dev/inode、digest，以及**本次实际编辑创建的容器**落到 `<state-dir>/intents/<harness>.json` → 核对目标 → `rename` → 核对目标身份」。因此 record 落盘失败或进程在提交与 record 保存之间中断时，intent 能指名 AMG 亲手写进哪个文件、亲手建过哪些容器。重试（目标在读取与提交之间被改动后按最新字节重算）会重新登记重试这一次的临时文件身份与容器归属，第二次编辑若发现容器已由他人建好，intent 就不再声称该容器。相反，pre-rename 的明确失败（权限、并发冲突、临时文件写失败）会清掉本步骤未提交的 intent（多文件安装只移除本步骤那一条，其它文件的证据保留），不会留下任何删除授权。rename 已发出但无法核实的 `unknown` 不产生 ownership，intent 保留可见。
9. **root 与整文件身份按真实目录/文件判定**：配置根按解析 symlink 后的真实目录 dev/inode 比较。换 root、或祖先 symlink 改指向均拒绝操作。共享配置按成员或区域 digest 判断条目归属；整文件 owned 产物仍要求当前文件身份与记录一致。符号链接目标不会被覆盖。
10. **崩溃后的人工路径（不假装全自动恢复）**：intent 存在但无法用「文件身份 + digest」核实（例如崩溃发生在 rename 之前而目标已被别人改动、或目标已不存在）时，`setup` / `unsetup` 都报 `conflict`、`exit 3`，**不删除任何用户内容，也不自动回滚**，intent 留在 `<state-dir>/intents/<harness>.json` 里等待处置。`setup` 在写入前先核实同名路径的旧 intent：可核实（目标仍是那次暂存的字节）才允许用新写入取代它，否则不覆盖、不清除，也不改写目标。人工核对顺序：读 intent 里的 `path` / `identity` / `digest`，对照目标当前字节与 `stat` 身份，确认后再决定删除该 intent 或手工修正配置；intent 不在，`unsetup` 就只按 record 行动。record 缺失 `identity` / `root_identity`、或 root 已不可解析时同样按冲突处理，需要人工确认。

### 4. 退出码

| 码 | 含义 |
| :--- | :--- |
| `0` | 成功（含 `unchanged` / `removed` / `noop` / `dry-run`） |
| `1` | 运行期错误（不可读、不可写、源缺失等） |
| `2` | 用法错误（未知 harness、缺参数） |
| `3` | 冲突：发现非 AMG 写入或已被他人改动的内容，已保留 |
| `4` | 该宿主只能人工安装（manual），未写任何文件 |

### 5. 隔离验证

```sh
./bin/amg setup claude-code --config-root /tmp/amg-home --state-dir /tmp/amg-state --json
CLAUDE_CONFIG_DIR=/tmp/amg-home claude mcp get amg          # 宿主真实读取到该 entry
PI_CODING_AGENT_DIR=/tmp/amg-home/.pi/agent pi --offline --no-session -p "hi"   # 扩展被加载并登记
./bin/amg unsetup claude-code --config-root /tmp/amg-home --state-dir /tmp/amg-state
```

`--config-root` 与宿主的 `CLAUDE_CONFIG_DIR` / `PI_CODING_AGENT_DIR` 组合让整套验证不触碰真实 HOME。`amg setup` 自身从不启动宿主会话、不调用模型。

## 七、Hub 模式远端接入

Hub 是一台常开网关，其他机器上的 Harness 以出站 HTTP 指向它。**本阶段只覆盖已有远端 Session 的登记、消息收发与未读红点**；Hub 不执行远端命令，也没有反向执行通道（反向执行属后续 `amg host`）。

### 1. 网络边界与部署事实

- Hub 无鉴权：连上即拥有该网关权限，安全边界完全由网络决定。只绑定 loopback、Tailscale 或私有 LAN 地址，绝不暴露到公网。
- `amg serve --mode hub` 只改变 `hello` 报告的部署模式与运维语义（Hub 不提供反向执行），不新增全局密钥、邀请码或 join 注册流程。
- 监听地址只由本机 CLI `amg serve --listen` 决定：它以 CLI 参数/`AMG_MODE` 为准，不存在通过管理 API 导入、恢复配置或远程改写监听地址的入口。API 管理面只能操作订阅者、订阅、插件与 App 资源，不能开启对外监听。
- 启动行为（`serve`）：
  - 绑定非 loopback 地址时向 stderr 打印无鉴权告警；`GET /api/v1/hello` 的 `trusted_network` 同时返回该告警。
  - `--mode hub` 却绑定 loopback 时打印告警，说明远端客户端无法到达，需要绑定具体可达地址（如 Tailscale IP）。
  - `--listen 0.0.0.0:PORT` / `[::]:PORT` 时启动日志打印实际绑定地址，并提示客户端必须使用该主机的具体地址，而不是 `0.0.0.0`。

示例（Tailscale IP + 随机端口，仅本次测试，不作为常驻服务）：

```sh
amg serve --mode hub --listen 100.90.73.69:17890 --data-dir <owned-dir> --web-dir web
# stderr:
# WARNING: AMG listening on non-loopback address (100.90.73.69:17890) without authentication. ...
# AMG listening http://100.90.73.69:17890
```

### 2. 远端客户端接入

在远端机器上，用同一个 `AMG_URL` 覆盖所有调用方：

| 调用方 | 接入方式 |
| :--- | :--- |
| CLI（`amg tool` / `amg session` / `amg mcp`） | `AMG_URL=http://<hub>:<port>` 或每条命令 `--url`；省略 scheme 按 `http` 补全 |
| Harness 扩展（OMP / Pi） | 进程环境 `AMG_URL`；扩展按规范化后的地址注册与轮询 |
| 宿主配置（Claude Code 等） | `amg setup <harness> --url http://<hub>:<port>` 写入宿主配置；`amg unsetup <harness>` 撤销 |
| 自检 | `amg doctor --url http://<hub>:<port>`；非 loopback 网关的本地 `--data-dir` 记 `storage.remote_gateway`（`unknown`），不测量远端磁盘 |

接入步骤（已有会话）：

```sh
export AMG_URL=http://100.90.73.69:17890
# 1. connect 先探测 hello（name/protocol/mode），再只读核验或最小登记会话
amg connect --harness omp --session <real-session-id> --workspace "$PWD" --output ./amg-mcp.json
# 2. 用会话身份发消息（五入参契约）
amg tool amg_send --session <real-session-id> \
  --json '{"format":"amg.message.v1","target":"<peer-session-id>","content":"ping"}'
# 3. 对端读取未读红点（不改变对方已读状态）
amg tool amg_apps --session <peer-session-id> --json '{}'
# 4. 对端回复
amg tool amg_send --session <peer-session-id> \
  --json '{"format":"amg.message.v1","target":"<real-session-id>","content":"pong"}'
```

验收口径：
- `hello` 报告 `mode: "hub"` 且协议一致；`connect` 报告的 `binding` 为 `verified (existing ...)` 或 `registered (new ...)`。
- 两个方向的 `amg_send` 均返回真实事件（含 `from` / `target` / `message.content`），接收方 `amg_apps` 的 `unread_count` 增加。
- 只读查询（`amg_apps` / `amg_app`）不改变目标会话的已读状态；`amg_open` 才标已读。
- 结束临时会话用 `amg session end <id>`；清理只针对本次测试创建的临时会话与临时数据目录，不影响既有默认会话。

### 3. 远端接入的常见失败与判定

| 现象 | 判定 |
| :--- | :--- |
| SSH 能登录，但 `curl <hub>/api/v1/hello` 超时 | 网络/服务层失败：不要以 SSH 成功冒充 HTTP 可达，先核对 Hub 进程与绑定地址 |
| `hello` 404 或返回非 `amg` | 地址不是 AMG 网关或版本过旧；`connect` 报 stage `connection` |
| `protocol` 不一致 | 客户端与网关版本不匹配，升级任一侧，不跨协议接入 |
| `connect` 报 `credentials in a URL are not supported` | 删除 URL 中的 userinfo，改用 `--token-file` / `AMG_TOKEN_FILE` |
| `doctor` 显示 `storage.remote_gateway` | 正常：远端网关的磁盘无法在本机测量，不伪造本地用量 |

## 八、持久连接与四宿主 setup（FAC-368）

`amg connect URL` 是持久连接模式：先 `GET /api/v1/hello` 校验 `name=amg` 与协议，再读取 `GET /api/v1/tool-schemas` 确认真实工具目录（至少含 `amg_apps`），最后写客户端绑定。它不登记 session，也不访问 `/api/v1/subscribers`；失败不落盘，同一连接重复执行保持文件字节不变。

客户端绑定默认位于 `~/.amg/client.json`，可用 `AMG_CLIENT_CONFIG` 重定位。顶层字段是 `url` 与可选的 `token_file`，以及 hello 的 `gateway` 事实；token 只存绝对路径，不存正文。

解析顺序统一为：显式 flag > 环境变量 > 持久绑定 > loopback 默认值；解析发生在 flag 解析之后，因此显式 `--url` / `--token-file` 不会被损坏的低优先级绑定挡住。持久绑定的 `token_file` 只在目标 URL 与该绑定自己的网关相同时继承：A 网关的 token 绝不会发给 B 网关，跨网关时必须显式给 `--token-file` 或 `AMG_TOKEN_FILE`。`setup`、`doctor`、`status`、`tool`、`mcp` 都读取同一份绑定；但每个宿主写入的入口仍然固化 setup 时解析出的 URL 与 token 绝对路径，不要求宿主进程继承 `AMG_CLIENT_CONFIG`。原始 `amg connect --harness ... --session ... --output ...` 单会话模式保留。

Codex 的 SessionStart hook 只使用 payload 的 `session_id` 与 `cwd` 登记，不伪造 `CODEX_SESSION_ID`。用户级安装的 bridge 必须从 `_meta["x-codex-turn-metadata"]` 取得会话 ID；缺失时明确失败，不读取共享的 `codex-session.id`。Runtime 按运行隔离的部署仍可使用它自己目录下的 ID 文件。Codex 不再返回 manual/exit 4；通知注入仍按注册表标为 manual。

OMP/Pi 安装会复制 `extensions/shared/*.ts`（排除 `*.test.ts`），因此 `hints.ts`、`endpoint.ts`、`sse.ts` 及后续模块不会遗漏。发行版二进制内嵌同一份 extension 源，`--extension-source` / `AMG_EXTENSION_SOURCE` 仅用于开发覆盖；显式来源不完整时直接报错，不会静默回退到其他目录或内嵌副本。

`amg doctor --json` 新增 `client.binding`、`client.credential` 检查：前者报告持久绑定是否存在与可用，后者报告 token 文件的可读性与权限。`setup` / `unsetup` / `doctor` 的 `--help` 正常退出 0。
