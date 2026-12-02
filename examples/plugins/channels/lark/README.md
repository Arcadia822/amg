# 飞书渠道 App（FAC-43）

把飞书（Lark）企业自建应用的长连接事件转换成 AMG 事件。可将一个具体 App 绑定给稳定 Agent 身份，通过普通订阅交给其 Runtime；对真人来信的回复默认用 `lark_reply` 落在同一个私聊会话（channel mode），`lark_thread_open` 的单聊线程与状态卡片只用于 Session 的临时工作线程。真人原消息保留接收／已读 Reaction，群管理与其它平台操作仍由 Agent 使用 lark-cli 或 MCP 工具完成。

## 目录与模块边界

| 路径 | 作用 |
| :--- | :--- |
| `lark/` | 渠道 App 本体：`plugin.json` 是 App 声明唯一来源（schema / delivery / 凭据），`main.go` 通过 `pkg/plugin` 说 stdio JSON-RPC |
| `internal/channel/` | 与平台无关的契约层：事件类型优先级、线程键、会话线程记录 CAS（`lane.records`）、发送结果判定表、stderr 日志器 |
| `internal/fakelark/` | 假飞书平台（bootstrap、ws 事件帧、token、发消息/回复、卡片 PATCH、五种发送失败模式），只给验收用 |
| `internal/plugintap/` | 验收用探针：透明转发子进程 stdin/stdout/stderr 并留档，用来断言协议流纯净、凭据不外泄 |

`examples/plugins/channels` 是**独立 Go module**，官方 `oapi-sdk-go/v3` 只进这里。网关 `go.mod` 不出现 IM SDK：网关只会用 stdio 协议跟这个插件说话。代价是根目录的 `go test ./...` 覆盖不到本 module，因此根 `Makefile` 的 `check` 显式进入本目录（`make check-channels`）。

## 一键创建与 setup（FAC-452）

`amg lark setup` 把「在开放平台手工建应用」换成一次扫码：CLI 走飞书 OAuth 2.0 Device Authorization Grant，确认后拿回 `client_id` / `client_secret`，校验凭据、写入保险箱并启用插件。下文的[手工路径](#安装与凭据)仍然有效，适合无法扫码或已有应用的环境。

```bash
# 交互式：打印确认链接并轮询，确认后一次性完成
amg lark setup --owner-open-id ou_xxxxxxxx --url http://127.0.0.1:17890

# 机器可读结果（永远不含 App Secret）
amg lark setup --json

# 非交互：先拿链接，稍后在任意机器上继续轮询
amg lark setup --no-wait
amg lark setup --device-code '<device_code>'

# 明确覆盖已有 lark/app_id（默认拒绝，避免悄悄建出第二个应用）
amg lark setup --replace
```

| 参数 | 作用 |
| :--- | :--- |
| `--template NAME` | 直接作为 registration `archetype` 传给平台，默认 `PersonalAgent`；未知模板的错误原样返回，不回退 |
| `--no-wait` | 只发起注册并打印链接 / `user_code` / `device_code` / 过期时间，不轮询 |
| `--device-code CODE` | 继续轮询已发起的注册；与 `--no-wait` 互斥 |
| `--json` | 输出结构化结果；字段见下 |
| `--replace` | 允许覆盖已有 `lark/app_id`；旧应用不会被自动删除 |
| `--owner-open-id ou_...` | 同时写入 `lark/owner_open_id`，供 `lark_thread_open` 开线程 |
| `--url URL` | 网关地址；远端 Hub 用同一个参数执行相同的 vault / plugin 调用 |
| `--plugin-path PATH` | 插件未安装时使用的清单路径，默认 `examples/plugins/channels/lark` |
| `--accounts-url` / `--openapi-url` | 覆盖飞书账号域 / 开放平台域，仅私有部署或假平台验收需要 |

流程：

1. **前置检查**：先读插件注册表。已安装时读取 `GET /api/v1/apps/lark/vault`；未安装时只有非 `--no-wait` 的调用才安装（缺少 `app_secret` 导致进程启动失败时，以注册表里的「已安装」为准）。`--no-wait` 因此没有网关副作用，只发起平台注册。已有 `lark/app_id` 且没有 `--replace` 时直接拒绝，不发起平台注册。
2. **发起注册**：`POST https://accounts.feishu.cn/oauth/v1/app/registration`，表单固定为 `action=begin`、`archetype=<--template>`、`auth_method=client_secret`、`request_user_info=open_id`。打印 `verification_uri_complete`、`user_code`、有效期与轮询间隔。轮询返回 `user_info.tenant_brand=lark` 时切换到 `accounts.larksuite.com` 一次。
3. **轮询**：`action=poll` + `device_code`。`authorization_pending` 继续；`slow_down` 按 RFC 8628 把间隔加 5 秒；`access_denied` / `expired_token` 明确失败。任何一次轮询都不晚于 `expires_in` 截止时间。
4. **凭据预检**：先用 `app_id` / `app_secret` 换 tenant token，再调 `GET /open-apis/bot/v3/info` 取本应用机器人 `open_id`。预检失败时**不写任何 vault 值**；错误只带 `app_id`（不含 secret），并提示到开放平台删除该应用后重试。
5. **统一提交**：按 `app_secret` → `app_id` → `bot_open_id` →（可选）`owner_open_id` 写入。`app_secret` 与 `app_id` 视为一对：`app_id` 写入失败且 secret 是本次新建时回滚 secret；`--replace` 场景不回滚（旧 secret 已被覆盖），错误会说明当前存储状态。
6. **启用插件**：`PUT /api/v1/plugins/lark/enabled`。失败时凭据已经保存，错误给出可复制的重试命令。

`--json` 顶层字段：

| 字段 | 说明 |
| :--- | :--- |
| `status` | `pending`（只发起注册）或 `configured` |
| `template` | 本次使用的 archetype |
| `device_code` / `user_code` / `verification_uri` / `verification_uri_complete` / `expires_in` / `interval` | 仅 `pending` 阶段返回 |
| `app_id` / `bot_open_id` / `owner_open_id` | 应用与身份设置；open_id 不是凭据 |
| `vault` | 已写入的名称与 `rev` 列表 |
| `plugin` | `installed` / `enabled` / `note` |
| `next_steps` | 可直接复制的后续命令（启用、owner 检查、订阅示例） |

错误与恢复：平台错误码原样带出（例如未知模板的 `error` / `error_description`），本地不回退模板；配置或网络错误附带可执行建议。任一写入失败都会列出**已写入的名称**，不会假装整体成功；`app_secret` 与 `app_id` 不会只写一半。`--device-code` 只续轮询，不会重复 `begin`。

安全：App Secret 只存在于 CLI 内存与 vault，只经写入请求体进入网关；stdout、stderr、`--json` 与错误文本都不出现 secret。`--no-wait` 打印的 `device_code` 是短期轮询句柄，不是凭据。

## 安装与凭据

无法扫码或已有应用时，按以下手工步骤写入同一组 vault 名称并安装插件：

```bash
# 1. 把应用凭据放进保险箱（值只从 stdin / --value-file 读入，不进命令历史）
printf '%s' 'cli_xxxxxxxx'        | amg vault put lark app_id
printf '%s' '企业自建应用 App Secret' | amg vault put lark app_secret

# 2.（推荐）显式声明本应用的机器人 open_id，省掉一次平台查询
printf '%s' 'ou_xxxxxxxx'         | amg vault put lark bot_open_id

# 3. 声明线程落地的那个人的 open_id（lark_thread_open 在 TA 的单聊里开线程）
#    留空时线程工具明确报错
printf '%s' 'ou_humanxxxxxxxx'    | amg vault put lark owner_open_id

# 4. 安装插件（网关会在事件订阅、重装、vault 变更后重新拉起进程）
amg plugin install examples/plugins/channels/lark --url http://127.0.0.1:17890
```

`lark/domain`（`LARK_DOMAIN`）默认 `https://open.feishu.cn`，只在假平台验收时指向本地假服务。

`plugin.json` 的 `command` 是 `go` + `args: ["run", "."]`，所以**从源码树安装要求本机有 Go 工具链和模块缓存**；打包（FAC-37）应改成预编译二进制。宿主会把子进程工作目录设为清单目录，`plugin.json` 以 `//go:embed` 编进进程，两边的声明不可能漂移。

## 将完整 App 交给稳定身份（FAC-428）

`lark` 是逻辑 App，不是用户的具体飞书实例。插件根据规范化 `LARK_DOMAIN` 与实际 `LARK_APP_ID` 声明稳定 `AppResource`，不使用 secret、机器人 open ID 或人类 `owner_open_id` 作为 AMG owner。更换同一实例的凭据不改变资源 ID；更换域名或实际 App ID 会得到另一个未绑定资源。

Core 维护显式绑定，App 继续维护平台连接、线程卡片和回执。未绑定时保持原有行为。只有受信任网络上的管理调用可以把已发现资源绑定到已存在的稳定 Agent；调用不得携带 Session 身份。绑定不创建接收规则，也不选择一个当前会话。

1. 从 `GET /api/v1/apps` 找到 `lark.resources` 中的具体资源 ID，核实当前平台与 App 配置。
2. 核实目标稳定 Agent 已登记，及其预期 Runtime 支持需要的 Harness。
3. 对该资源调用 `PUT /api/v1/apps/lark/resources/<resource ID>/owner`，请求体为 `{"owner_id":"<stable Agent ID>"}`。同一绑定可重复读回，已有不同 owner 时拒绝，不隐式转移。
4. 从该身份的真实登记会话调用普通 `amg_subscribe`，给出 `app=lark`、精确 `resource_id`、需要的事件过滤，以及 `mode=new-session` 的完整启动快照。`card.action` 仍只支持 `in-session`，因此持久接收规则须明确选择消息类型。

新实例消息只保存一份。Core 在准入时固定其 owner 受众，随后复用订阅修订、启动限额和 Runtime 请求身份。`new-session` 每次匹配创建全新会话；不会选择或恢复一个当前 Hornet Session。替代会话显式使用同一稳定 owner，可主动读取保存期内的实例历史，不会收到重连补投的通知。

工作线程优先使用原 Session 的精确受众。App 创建的 `session_scoped` 订阅固定具体资源与线程 channel，结束或取消后仍保留终态范围。晚到回复不能触发 owner 规则，同 owner 的新会话也不接管旧线程。同一 owner 的工作 Session 可使用不同 workspace 或 Harness；另一个 owner 调用线程工具会在任何平台副作用前被拒绝。

### 迁移与激活边界

升级增加资源元数据、实例选择和受众事实，不自动认领任何资源。没有具体实例证据的旧事件、订阅与线程继续作为 legacy 数据，不根据今天的配置改写归属。显式绑定只改变之后的新实例事件；已保存事件的受众不会因解绑、替换会话或更换配置而扩大。旧活动线程缺少实例归属时，激活前须按管理接口返回的具体要求对账，不自动将它升级成 owner 线程。

部署前由协调者安排一致的数据目录备份与版本切换。引入新受众和范围事实之后，回退须同时考虑数据快照，不能只替换旧二进制。绑定、解绑与共享网关重启都由协调者执行；此功能的隔离实现与假平台验证不代表真实用户 App 已绑定或部署。平台断线期间未送入 AMG 的事件仍不在 retained 保证内。

绑定读回为 `GET /api/v1/apps/lark/resources/<resource ID>/owner`。如需撤回本次绑定，先取消本次配置的持久接收规则，再对相同 `/owner` 路径执行 `DELETE`，请求体仍为 `{"owner_id":"<expected current owner>"}`，最后 GET 确认。解绑不需要换凭据或重启，不删除历史、不转移旧 owner 私有事件，也不释放旧工作线程给新会话。存在 legacy lane 时绑定前置检查返回具体拒绝；旧连接仍按未绑定模式运行，不可通过删除历史记录来绕过它。

## 事件映射

一条平台消息只产生一个事件，优先级固定：

`message.mention` > `thread.reply` > `message.received`

| 场景 | `type` | 关键字段 |
| :--- | :--- | :--- |
| 群里 @ 了**本应用**的机器人 | `message.mention` | `mentions_bot=true` |
| 单聊任意消息 | `message.mention` | 单聊即对本机器人说话，`mentions_bot=true` |
| 群里 @ 的是别的机器人 / 没有 @ | `message.received` | `mentions_bot=false` |
| 未 @ 本机器人的线程回复 | `thread.reply` | `thread_id`（线程根）、`root_id`、`parent_id` |
| 卡片按钮点击 | `card.action` | `operator`、`action`（按钮 value 原样） |

- `dedup_key`：消息事件用平台 `message_id`；卡片回调优先用平台 `event_id`，缺失时用按钮 value 与 operator。相同回调重推只存一条事件。
- `merge_key`：`thread:<线程根>`，同一线程的后续通知替换上一条。
- `source.verified` 恒为 `false`：长连接没有入站验签，插件不声称验过。
- 频道（`channel`）：真人在线程里的消息带 `thread.<thread_id>`（该 Session 的 lane 频道，见下节）；机器人自己的消息、卡片回调、线程外消息不带频道。
- `chat_type` 只取 `p2p` / `group`，两种都不是时（例如卡片回调只带会话 ID、或平台给出未识别的取值）该字段**缺席**，而不是填一个 schema 不收的值。
- `data.text`：文本消息取 `content.text`；富文本 `post` 保留标题，并按 locale、二维段落与元素顺序展平为同一条可读正文，优先使用非空 `content_v2`，回退到 `content`。正文保留 `@`、超链接（`[文字](href)`）、段落换行，以及图片 `image_key` 与文件 `file_key` / `file_name` 引用标识；链接地址、引用 key、Markdown 行内代码与围栏代码块不受 mention 替换影响。实时接收与线程回补均支持此渲染；缺少名称的 `@` 在实时接收时可通过事件的 mentions 映射解析，回补时保留平台标识。无法识别的元素以显式上下文标注，内容缺失或无法解析时给出明确提示。`message_type` 仍为 `post`，事件类型判定、`dedup_key`、`merge_key`、频道与通知语义不变。

## 接收与已读回执（FAC-392）

真人消息成功发布到 AMG 后，插件在原消息添加 `OneSecond`（⏳）；Agent 调用 `amg_open`、Core 提交 `seen` 后，来源 App 的 `event.read` 回调把目标状态推进为 `read`，worker 添加 `CheckMark`（✅）并删除本应用的 `OneSecond`。普通详情查询、宿主收到通知、清除红点和业务完成不推进平台回执；机器人自身消息与卡片按钮事件不标记。

目标状态和已渲染状态保存在 App 私有文档 `message.receipts`，采用 CAS 提交。worker 在变更时唤醒，并每 5 秒对账；平台失败只记日志，目标状态保留待重试。已读不可回退，快读早于接收记录、重复读取、重推或本地记录压缩均不能把 ✅ 改回 ⏳。平台 Reaction 查询按应用身份区分，只删除本应用的未读标记。

文档最多保留 512 条记录，新记录优先淘汰最旧的已完成已读记录；全部仍待处理时拒绝新增回执记录并记录错误，消息准入与读取结果不受影响。App 停用期间不更新平台；Core 无法联系来源 App 时只记录回调错误，不保证补发该次回调。

## 会话线程（`lane.records`）

目标是让任何一个 Session 都能通过一次机器人单聊找到人类：一个 Session 一条线程，人在线程里回一句，消息就回到那个 Session；状态卡片说清这个 Session 现在能不能收到。

工具 `lark_thread_open`（`{content, title?}`）：

- **首次调用**：在 `lark/owner_open_id`（`LARK_OWNER_OPEN_ID`）的单聊里发一条文本 M0，再对 M0 以 `reply_in_thread=true` 回复一张状态卡片 M1；从平台回包里取 `thread_id`，写入 lane 记录，并以 `created_by_app` 身份为调用者建一条 `in-session` 订阅：`{app: lark, channel: thread.<thread_id>, enable-notify: true}`。返回 `{lane_id, thread_id, channel, root_message_id, thread_message_id, reused:false}`。
- **已有开启中的 lane**：把 `content` 追加到那条线程里（`reply_in_thread=true`），返回同一个 lane 且 `reused:true`；不新建卡片，也不会开第二条线程。订阅用 lane 派生的固定 id 重述一遍，重复调用落在同一条记录上，不会给一个线程挂两个接收者。
- **没有配置 owner**：明确报错并说明缺哪个设置，不写任何平台请求。
- **记录已满**：`lane_store_full`。上限 `LaneMax=256` 条；满了先挤掉最旧的**已关闭**记录，只有全部记录都还开着才拒绝——不肯为一条新线程丢掉一条还在路由回复的旧线程。容量在写平台之前检查，所以不会留下一条永远收不到回复的线程。
- 平台创建了线程却**没回 `thread_id`** 时直接报错：没有线程身份就没有频道，编一个频道名只会匹配到别的线程。

状态卡片（`card.go` 的 `laneCard`，Schema 2.0，无表单和按钮）：

| 状态 | 判定 | 卡片文案与颜色 |
| :--- | :--- | :--- |
| `online` | 事实存在且 `endpoint_online=true` | 会话在线：这条线程的新消息会送到该会话（green） |
| `offline` | 事实存在、会话未结束、`endpoint_online=false` | 会话离线：新消息保留在线程里，**不会自动重放到会话**，重连后也不补发（orange） |
| `ended` | 事实 `status=ended` | 会话已结束：这条线程不再送到任何会话（grey） |
| `unknown` | 没有该会话的事实，或事实读取失败 | 会话状态未知：无法确认能否送到（blue） |

卡片正文另带会话短 ID、lane ID 与「最近在线」（`endpoint_seen_at`）。文案只描述消息去哪儿，从不承诺送达。

状态看护：激活后起一个 goroutine（`status.go`），每 5s 读一次开启中的 lane、批量调 `SessionFacts(ids)`，**只在状态变化时** patch M1 并把 `rendered` 落盘；patch 失败只记日志、不写 `rendered`，下一轮自动重试。`ended` 的卡片刻意先 patch 再关 lane；关掉的 lane 不再被读取或重绘。
已知边界：状态看护只在 App 激活期间运行；`rendered` 是「卡片当前显示什么」，它不参与路由判断。

## 旧线程保留隔离

没有 `resource_id` 的旧 lane 默认继续阻止完整 App 绑定，关闭状态本身不足以解除阻止。
可信管理面可显式调用 `POST /api/v1/apps/lark/resources/<concrete-resource-id>/legacy-isolation`，
不携带 Session、bearer 或 owner 参数。该操作要求全部未归属 lane 已关闭、其原 worker 的持久事实为
`ended`，且 lane/thread 标识完整一致；活动或缺少终态事实的记录会使整次操作失败。

操作只原子提交独立的 `legacy-thread-isolation` 文档，保存 lane 摘要与线程拒绝记录，
不改写、归属或删除 `lane.records` 及历史事件。重复调用不增加记录或修订号。
这些拒绝记录不属于当前配置的 App 实例：Core 在 worker/owner 分流之前按 App 内的旧线程标识拒绝事件，
即使重启、解绑、换 owner、换具体实例或原 lane 再次打开，也不会把晚到回复转给 owner 或 Runtime。
只有源 lane 仍关闭且与隔离摘要一致时，绑定检查才接受这条旧记录。隔离不提供历史读取或订阅权限。

## 本机器人身份（`mentions_bot` 的唯一判定）

平台的事件只说明「某个机器人被 @ 了」，不会说「这就是你」。本插件因此只认两种证据：

1. 运维显式声明的 `lark/bot_open_id`（`LARK_BOT_OPEN_ID`，`ou_` 开头）；
2. 否则在激活时用 tenant_access_token 调官方 `GET /open-api/bot/v3/info`，取本应用机器人的 `open_id` 并缓存；失败按 30s 间隔重试。

群消息只有**被 @ 者的 open_id 与上述身份完全相等**才算 `message.mention`；解析不出身份时群里的 @ 一律不算（宁可少唤醒一次，也不能因为别的机器人被 @ 就冷启动会话），单聊不受影响。日志会写明「identity unresolved」，修法是声明 `lark/bot_open_id`。


## 机器人通道（bot_channel，FAC-439）

本应用的 manifest 声明 `bot_channel`：入站类型是 `message.mention` 与 `message.received`，会话路径是 `data.chat_id`。声明本身只说明提供方支持；资源要经 `explicit-owner` 绑定才算 `bound`，要等真实的一次「入站消息已投递 + 同一会话的发送回执」被 Core 记录后才是 `verified`。

manifest 的 `modes` 是这份实现的权威开关：`["core","thread","group","group_thread"]` 分别对应 `lark_reply`、`lark_thread_open`、群绑定与群工具、群内话题线程（与群共用同一套绑定和工具）。插件按声明注册工具：去掉 `core` 就不注册 `lark_reply`，去掉 `thread` 就不注册 `lark_thread_open`，没有 `group` / `group_thread` 时群资源不声明、群消息不落事件、群管理与群 reconcile 直接拒绝且不排程。声明缺 `modes` 或出现未知值时进程启动即失败，不注册空表面。

### 单聊仅 owner

`bot_channel` 的 channel mode 只代表 **owner 的私聊**：唤醒的 Session 带着 owner 的权限上下文，`lark_reply` 也以 owner 的身份作答。因此入站就该把范围收窄到 owner 本人：

- **过滤点**：`chat_type == p2p` 且发送者为真人。配置了 `lark/owner_open_id` 时，发送者 open_id 必须与它完全相等；不相等就丢弃该消息——**不发布事件、不记录回执、不产生任何平台调用**，只写一行 stderr 日志说明被拒，平台侧仍按已接收确认（不触发重推）。
- **未配置 owner 时不做归属过滤**：`lark/owner_open_id` 为空时 p2p 入站保持原样投递（`lark_thread_open` 会因为没有 owner 而报错，但入站本身不会被拒）。这是**当前的安全边界**：部署 channel mode 必须配置 owner，否则任何能给机器人发私聊的租户成员都能唤醒 owner 的 Session。
- **群聊与客户群不受影响**：群 @、群旁听与客户群白名单走各自的判定，不因这条规则变化。

`amg_send`（统一外发、回复与更新契约）与向后兼容入口 `lark_reply`：

- **主动外发（`mode: "send"`，默认）**：当 `target` 为当前 `owner_id` 所绑定在线会话指向的 `feishu_<resource_id>` 时，通过 `lark/owner_open_id` 直接向 owner 私聊发送消息，并返回平台 `message_id` / `conversation_id` 回执。未绑定、跨 owner、已结束会话、客户群资源（`feishu_grp_*`）及未授权群聊目标一律在写入平台前拒绝；仅出站主动发送不会将 `amg_channels` 伪记为 `verified: true`。传 `Idempotency-Key` / `amg/operation-id` 时按 `(resource, session, operation_id)` 派生稳定飞书 `uuid`。
- **回复模式（`mode: "reply"` 或传入 `reply_to_event_id`）**：指定被回复的入站 `event_id`（以及可选的 `reply_in_thread: true` 在原消息话题内回复），完全复用 Core 预检（`PrepareBotChannelReply`）、独占认领、幂等键 `(app, resource, event_id)` 与 `amg_channels` 双向 `verified` 记录（`RecordBotChannelReply`），拒绝路径调用 `AbandonBotChannelReply`。
- **原地卡片更新（`mode: "update"` 或传入 `message_id`）**：指定目标交互卡片的平台 `message_id` 及新的标准 `card_spec`（推荐，自动编译为 Schema 2.0 卡片）或完整 Schema 2.0 `card` JSON，复用 `Im.Message.Patch` 原地替换卡片内容（例如将已处理的决策卡 / 交接卡更新为 `resolved` 并设置按钮 `disabled: true`），不产生新消息也不将 `amg_channels` 伪记为 `verified: true`；拒绝 `render_mode: "text"`、缺少 `message_id`、非法 `message_id`、纯文本 `content` 兜底、非 Schema 2.0 卡片、客户群资源及未授权调用方。
- **统一 Schema 2.0 卡片与纯文本渲染（`render_mode` / `card_spec` / `card`）**：`amg_send` 主动外发与回复模式默认 `render_mode: "card"` 要求提供唯一标准 `card_spec`（按 Epic 分组汇报 `epics[]`、零散任务 `other_tasks`、仅真实阻塞/需接管时填 `blockers`/`handoffs[]`、默认折叠单行 `tasks[]`，自动编译为 Schema 2.0 `msg_type: "interactive"`，组件上限 190、报文上限 24000 字节）或完整 Schema 2.0 `card` JSON 对象（已禁用纯 Markdown `content` 兜底渲染为卡片）；仅在需要简短单行纯文本确认时传 `render_mode: "text"`（`msg_type: "text"`）。`update` 模式固定使用 Schema 2.0 交互卡片。
- **向后兼容 `lark_reply`**：继续保留为纯文本直接回复工具（输入 `event_id` 与 `content`，固定使用 `msg_type: "text"`），内部与 `amg_send` 回复模式共用同一套预检、认领、发送与验证逻辑。

### 使用顺序：channel mode 优先

编排、多任务进度、持续汇报与 checkpoint 都是对人说的话，默认走 `amg_send` 的 channel mode：先用只读的 `amg_channels` 看该 App 的 `supported` 与具体资源的 `bound` / `verified`，选定已绑定资源 `feishu_<resource_id>`，主动触达直接调用 `amg_send`，答复真人来信则携带 `reply_to_event_id`（或兼容使用 `lark_reply`）。回复落在原私聊会话，不新开临时工作线程。

`lark_thread_open` 只用于当前 Session 的临时工作线程（thread mode），不是人机主通道，也不能替代「回答某一条来信」：线程消息不会被当成 channel 证据，编排汇报也不该静默开一条人不会去读的线程。

- 三级事实分开看：`supported` 只是 manifest 的提供方声明；`bound` 是 `explicit-owner` 绑定；`verified` 只有一次真实的「入站已唤醒本 Session + 同会话发送回执」被 Core 记录后才成立。`bound` 不等于 `verified`，只出站、临时线程与手动补读都不算。
- `amg_send`（主动外发、回复与更新模式）均通过标准 `card_spec` 或自定义 Schema 2.0 `card` JSON 渲染交互卡片（纯文本确认显式传 `render_mode: "text"`）；`lark_reply` 仍只发普通文本。
- 预检被拒（未绑定、事件没有真正唤醒本 Session、不是单聊、跨 owner 或未授权群聊）时没有任何平台副作用，不得改用线程工具把同一段话发出去；传输失败、5xx 与无法解析的应答属于结果未知，不得盲目重发，认领会按租约转为 `ambiguous`。

`lark_thread_open` 建立的会话线程是临时工作通道，**不构成** bot_channel 验证证据。真实飞书双向收发仍需在已授权的真实应用上按验收脚本执行；本仓库的假平台测试只证明逻辑与判定，不代表真实通道已通过。

## 真实限制（必须知道）

1. **集群/多消费者分流**：同一个飞书应用只要还有别的消费者（另一台 AMG、`lark-cli event consume`），长连接事件会被随机分给其中一个。必须用**专用**企业自建应用。
2. **断线不补拉**：SDK 负责重连（无限重试 + 抖动），但断线期间平台已投递的事件不会补发；本插件不实现补拉。连接状态只写 `conn.status` 文档与 stderr，绝不因此发布事件。
3. **3 秒确认窗口**：Core 慢时平台会重推；去重靠 `dedup_key`。若 Core 长时间不可用，平台重推耗尽后该事件丢失。
4. **身份解析失败**：见上节；这是有意的 fail-closed，代价是群里的 @ 不唤醒。
6. **旁听范围取决于租户审批**：全量群消息需要 `im:message.group_msg`（敏感权限，需管理员批准）。没有该权限时插件仍可用，但只能收到 @ 与单聊。
8. **工具**：本插件不声明 behaviors；支持通过 `amg_send`（`OnSend` / `message_sender`）统一执行主动外发、入站事件回复与 Schema 2.0 卡片渲染，并保留 `lark_reply`（纯文本回复兼容入口）与 `lark_thread_open`（owner 单聊里的临时工作线程和状态卡片）。
9. **卡片回调版本**：只用新版 `card.action.trigger`（旧版「消息卡片回传交互」不支持长连接）。
10. **`source.verified=false`**：长连接没有可校验的签名；不要把渠道事件当作可信入站。

## 需要开通的权限与平台配置

- 事件订阅方式：**长连接**；订阅事件 `im.message.receive_v1`、回调 `card.action.trigger`，并已发版。
- 权限：`im:message`（发送/回复/更新卡片）、`im:message.p2p_msg:readonly`、群 @ 读取；旁听另需 `im:message.group_msg`（审批）。
- 应用已启用机器人，并被拉进测试群；`bot/v3/info` 需要 tenant_access_token（`im:chat` 相关基础权限随应用默认即可）。
- 自动回执需要平台 Reaction 查询、创建、删除权限（`im:message.reactions:read`、`im:message.reactions:write_only`）；机器人须能访问原消息所在会话。
- `lark_thread_open` 要往**人类单聊**里发消息：`lark/owner_open_id` 指向的人必须在应用可用范围内（否则发送以业务码被拒，工具明确报错），并且应用具备单聊发送能力。

## 验收状态

**已实现并验证（本轮实际执行）**：

```bash
cd examples/plugins/channels && go test ./...          # 单元 + 端到端（本 module 全部测试）
cd ../.. && make check                                  # 根检查，含 check-channels
```

端到端套件（`acceptance_test.go` + `harness_test.go`）使用真实 plugin registry、Core、插件进程与官方 SDK，对接 `internal/fakelark` 假平台，覆盖：

- @ 本机器人 → `message.mention` → `new-session` 订阅花掉**恰好一次** Runtime 创建请求 → Harness 按 trigger 登记后 trigger 为 `started` 且指向该 AMG Session → 该会话 `amg_open` 读回 `data.text` / `message_id` / `mentions_bot`；
- @ 别的机器人、未 @ 的群消息：只存事件、只有红点、无通知、不花启动额度；
- 同一帧重推：ack 后只存一条、不再启动；
- 卡片回调作为原始 `card.action` 事件保存。
- 真实插件进程的 stdout 逐行都是 JSON-RPC 2.0 帧，stdout/stderr、落库事件、发往平台的卡片里 App Secret 命中 0 次。
- `lark_thread_open`（单元 + 假平台，本轮新增）：首调 = 一条文本 + 一张线程内状态卡片 + lane 落盘 + `in-session` 订阅（频道为该线程）；再调 = 追加到线程且 `reused=true`，不开第二条；无 owner、空 content、记录已满（`lane_store_full`）都在写平台前拒绝；事实读不到时卡片渲染 `unknown`；
- 状态看护：状态变化才 patch M1 并写 `rendered`，未变化不重复 patch；patch 被拒后 `rendered` 不变、下一轮成功才落盘；`ended` 先 patch 再关 lane；真人线程回复携带线程频道。
- 回执：真实网关 → stdio 插件 → 官方 SDK → 假平台，覆盖接收 ⏳、普通详情不变、`amg_open` 后 ✅、平台拒绝仍提交 `seen`、重复读取不重复写入；单元测试覆盖快读、重推、平台失败恢复与记录压缩后的已读单调性。
- 真实飞书 Reaction API（2026-11-04）：回放用户已有原消息，独立 CLI 查询确认无标记 → `OneSecond` → 仅 `CheckMark`，应用身份归属匹配。证据保留在 `.amg/logs/verify-amg/fac392-receipts/live-reactions.json`；临时探针已删除。该验证覆盖真实权限、Reaction 类型和转换，不覆盖新消息的长连接投递，不代表用户当前网关已部署本改动。

**未验证（不得当成通过）**：

- **真实飞书完整接收链路（L2）仍未验证**。本次仅通过已有原消息回放验证真实 Reaction API；需要独占应用的长连接与真人新消息，才能证明本版本接收至已读的完整生产链路。当前网关未重启。
- 断线重连后的行为只由 SDK 保证，本轮验收未构造「断线期间事件」；平台本身也不补发。
- 打包形态（预编译二进制）未做；当前安装走 `go run .`。
- `lark_thread_open` 与状态卡片的**真实平台行为**（`reply_in_thread` 返回的 `thread_id`、`PATCH /im/v1/messages/{id}` 的权限与 30KB 上限）只在假平台验证过；L2 未连通前不得认为真实租户可用。
- 状态看护是**轮询对账**（5s），不基于 `SubscribeSessionFacts` 通知；延迟上限就是一个轮询周期，且 App 停用期间没有对账，重新激活后一轮内自愈。

## 测试基建说明

`fakelark` 实现三类端点：`/callback/ws/endpoint`（bootstrap）、`/ws`（SDK `ws.Frame` pbbp2 事件帧 + ack）、`auth/v3/tenant_access_token/internal`、`/open-apis/bot/v3/info`、`im/v1/messages` 与 `…/reply`（记录 `uuid`、调用次数、是否线程回复；回包含 `chat_id`，线程回复另含确定性的 `thread_id`）、`PATCH /open-apis/im/v1/messages/{id}`（记录被更新的卡片内容）。发送失败有五种模式：业务拒绝、500、写出后断连、成功但无 message_id、token 拒绝。

`plugintap` 把插件进程的 stdout/stderr 各复制一份到文件后再转发；验收据此断言「网关看到的 stdout 只有协议帧」和「凭据不落任何流」。它只是测试支持，不参与安装。
