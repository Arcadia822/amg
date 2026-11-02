# 飞书渠道 App（FAC-43）

把飞书（Lark）企业自建应用的长连接事件转换成 AMG 事件，并承担渠道自己必须持有的两类写操作：投递问题卡片，以及为每个 Session 在人类单聊里开一条**线程**（`lark_thread_open`）并维护其状态卡片。除此之外不写飞书——任意回复、加表情、群管理都由 Agent 自己用 lark-cli 或 MCP 工具完成。

## 目录与模块边界

| 路径 | 作用 |
| :--- | :--- |
| `lark/` | 渠道 App 本体：`plugin.json` 是 App 声明唯一来源（schema / delivery / ask / 凭据），`main.go` 通过 `pkg/plugin` 说 stdio JSON-RPC |
| `internal/channel/` | 与平台无关的契约层：事件类型优先级、线程键、待答问题 CAS（`ask.pending`）、会话线程记录 CAS（`lane.records`）、发送结果判定表、stderr 日志器（FAC-45 复用） |
| `internal/fakelark/` | 假飞书平台（bootstrap、ws 事件帧、token、发消息/回复、卡片 PATCH、五种发送失败模式），只给验收用 |
| `internal/plugintap/` | 验收用探针：透明转发子进程 stdin/stdout/stderr 并留档，用来断言协议流纯净、凭据不外泄 |

`examples/plugins/channels` 是**独立 Go module**，官方 `oapi-sdk-go/v3` 只进这里。网关 `go.mod` 不出现 IM SDK：网关只会用 stdio 协议跟这个插件说话。代价是根目录的 `go test ./...` 覆盖不到本 module，因此根 `Makefile` 的 `check` 显式进入本目录（`make check-channels`）。

## 安装与凭据

```bash
# 1. 把应用凭据放进保险箱（值只从 stdin / --value-file 读入，不进命令历史）
printf '%s' 'cli_xxxxxxxx'        | amg vault put lark app_id
printf '%s' '企业自建应用 App Secret' | amg vault put lark app_secret

# 2.（推荐）显式声明本应用的机器人 open_id，省掉一次平台查询
printf '%s' 'ou_xxxxxxxx'         | amg vault put lark bot_open_id

# 3. 声明线程落地的那个人的 open_id（lark_thread_open 在 TA 的单聊里开线程）
#    留空时线程工具明确报错，提问能力照常工作
printf '%s' 'ou_humanxxxxxxxx'    | amg vault put lark owner_open_id

# 4. 安装插件（网关会在事件订阅、重装、vault 变更后重新拉起进程）
amg plugin install examples/plugins/channels/lark --url http://127.0.0.1:17890
```

`lark/domain`（`LARK_DOMAIN`）默认 `https://open.feishu.cn`，只在假平台验收时指向本地假服务。

`plugin.json` 的 `command` 是 `go` + `args: ["run", "."]`，所以**从源码树安装要求本机有 Go 工具链和模块缓存**；打包（FAC-37）应改成预编译二进制。宿主会把子进程工作目录设为清单目录，`plugin.json` 以 `//go:embed` 编进进程，两边的声明不可能漂移。

## 事件映射

一条平台消息只产生一个事件，优先级固定：

`question.answered` > `message.mention` > `thread.reply` > `message.received`

| 场景 | `type` | 关键字段 |
| :--- | :--- | :--- |
| 群里 @ 了**本应用**的机器人 | `message.mention` | `mentions_bot=true` |
| 单聊任意消息 | `message.mention` | 单聊即对本机器人说话，`mentions_bot=true` |
| 群里 @ 的是别的机器人 / 没有 @ | `message.received` | `mentions_bot=false` |
| 非作答的线程回复 | `thread.reply` | `thread_id`（线程根）、`root_id`、`parent_id` |
| 卡片按钮点击（未命中任何问题） | `card.action` | `operator`、`action`（按钮 value 原样）、无 `correlation_id` |
| 命中待答问题的卡片点击或线程回复 | `question.answered` | `correlation_id`、`answer{option_id,text,responder,via}` |

- `dedup_key`：消息事件用平台 `message_id`；卡片回调优先用平台 `event_id`，缺失时用 `card|correlation|option|operator`。同一帧重推只存一条事件。
- `merge_key`：`thread:<线程根>`，同一线程的后续通知替换上一条。
- `source.verified` 恒为 `false`：长连接没有入站验签，插件不声称验过。
- 频道（`channel`）：真人在这条线程里的消息、以及命中该 Session 待答问题的卡片点击，都带 `thread.<thread_id>`（该 Session 的 lane 频道，见下节）；其他消息留空。机器人自己的消息、线程外的消息一律留空——凭空造一个频道会把事件投给不相干的订阅。`chat_id` 是平台会话 ID，回复与提问都用它定位。
- `chat_type` 只取 `p2p` / `group`，两种都不是时（例如卡片回调只带会话 ID、或平台给出未识别的取值）该字段**缺席**，而不是填一个 schema 不收的值。

## 提问与作答

Agent 用 `amg_ask` 提问，`target` 语法严格：

- `chat:oc_...` —— 发到会话（新建消息）
- `user:ou_...` —— 私聊指定人（按 open_id）
- `thread:om_...` —— 在指定消息的线程里回复

发送即约定：**先落盘待答记录，再取 token，最后发卡片**；卡片的按钮 value 只含 `amg_cor`（Core 铸造的 correlation）与 `opt`（选项 ID），请求的 `uuid` 就是 correlation，平台窗口内的重复投递只会得到同一张卡片。

作答校验（任一条不成立就只是普通 `card.action` / `thread.reply`，Core 永远不会据此结项）：

- 卡片点击：correlation 必须存在；本插件**已知**的身份必须由回调原样给全且相等——会话一致、已回填的卡片消息 ID 一致；回调没带 `context`（或缺会话 / 消息 ID）时**一律不结项**，因为 SDK 允许这些字段缺席，而 Core 只校验 app、答案类型和 correlation。选项必须是问题声明过的。
- 线程回复：按**直接 parent 优先**匹配（同一条线程里可以有两个 Session 各自提问，回复的是哪张卡片就结哪张），parent 不是卡片时才回退到 `root` / 线程 ID；会话一致、是真人发的；问题声明过选项时，文本必须命中某个选项（`id` 或 `label`，去空白、忽略大小写）。
- 作答人记进 `data.answer.responder`，来源记进 `via`（`card` / `thread_reply`）。群内任何人都能作答（D4 默认）。
- **查待答记录失败时整帧失败，绝不先发一个无 correlation 的事件再确认**：先发布会让该帧的 `dedup_key` 被一条错误的普通事件占掉，答案永远丢失。两条路径的补救手段不同：
  - **消息事件**：返回错误 → 长连接以失败 ack 平台 → 平台重推，重推时记录已可读，答案照常结项。
  - **卡片回调**：这里不承诺自动重投（被拒绝的卡片回调不会被平台再投一次），失败只意味着这次点击没有落库、也不会弹「已记录」；用户再点一次（同一 correlation）即可作答。

发送结果三态（`internal/channel/dispatched.go`）：**拒绝**（校验失败、取 token 失败、平台业务码、4xx）、**成功**（拿到平台 message_id）、**不明**（写出后超时/断连、5xx、回包不可读）。只有「拒绝」会清理问题；「不明」记为 `unknown` 且**永不重发**（首次请求可能已经到达真人）。

## 会话线程（`lane.records`）

目标是让任何一个 Session 都能通过一次机器人单聊找到人类：一个 Session 一条线程，人在线程里回一句，消息就回到那个 Session；状态卡片说清这个 Session 现在能不能收到。

工具 `lark_thread_open`（`{content, title?}`）：

- **首次调用**：在 `lark/owner_open_id`（`LARK_OWNER_OPEN_ID`）的单聊里发一条文本 M0，再对 M0 以 `reply_in_thread=true` 回复一张状态卡片 M1；从平台回包里取 `thread_id`，写入 lane 记录，并以 `created_by_app` 身份为调用者建一条 `in-session` 订阅：`{app: lark, channel: thread.<thread_id>, enable-notify: true}`。返回 `{lane_id, thread_id, channel, root_message_id, thread_message_id, reused:false}`。
- **已有开启中的 lane**：把 `content` 追加到那条线程里（`reply_in_thread=true`），返回同一个 lane 且 `reused:true`；不新建卡片，也不会开第二条线程。订阅用 lane 派生的固定 id 重述一遍，重复调用落在同一条记录上，不会给一个线程挂两个接收者。
- **没有配置 owner**：明确报错并说明缺哪个设置，不写任何平台请求；提问（`amg_ask`）不受影响。
- **记录已满**：`lane_store_full`。上限 `LaneMax=256` 条；满了先挤掉最旧的**已关闭**记录，只有全部记录都还开着才拒绝——不肯为一条新线程丢掉一条还在路由回复的旧线程。容量在写平台之前检查，所以不会留下一条永远收不到回复的线程。
- 平台创建了线程却**没回 `thread_id`** 时直接报错：没有线程身份就没有频道，编一个频道名只会匹配到别的线程。

状态卡片（`card.go` 的 `laneCard`，`update_multi=true`，没有表单和按钮）：

| 状态 | 判定 | 卡片文案与颜色 |
| :--- | :--- | :--- |
| `online` | 事实存在且 `endpoint_online=true` | 会话在线：这条线程的新消息会送到该会话（green） |
| `offline` | 事实存在、会话未结束、`endpoint_online=false` | 会话离线：新消息保留在线程里，**不会自动重放到会话**，重连后也不补发（orange） |
| `ended` | 事实 `status=ended` | 会话已结束：这条线程不再送到任何会话（grey） |
| `unknown` | 没有该会话的事实，或事实读取失败 | 会话状态未知：无法确认能否送到（blue） |

卡片正文另带会话短 ID、lane ID 与「最近在线」（`endpoint_seen_at`）。文案只描述消息去哪儿，从不承诺送达。

状态看护：激活后起一个 goroutine（`status.go`），每 5s 读一次开启中的 lane、批量调 `SessionFacts(ids)`，**只在状态变化时** patch M1 并把 `rendered` 落盘；patch 失败只记日志、不写 `rendered`，下一轮自动重试。`ended` 的卡片刻意先 patch 再关 lane；关掉的 lane 不再被读取或重绘。
已知边界：状态看护只在 App 激活期间运行；`rendered` 是「卡片当前显示什么」，它不参与路由判断。

## 待答记录（`ask.pending`）的生命周期

一个 App 一份文档，写入在发送之前，读取在作答时。回收契约（`internal/channel/pending.go`）：

| 记录 | 是否回收 |
| :--- | :--- |
| 已作答 | 作答后保留 24h（迟到的重复点击/重复回复仍认得是同一件事），之后丢弃 |
| 有 deadline 且未作答 | `deadline + 1h` 之后丢弃；Core 在该时刻起就拒绝迟到的答案，记录再留着也无法结项 |
| 无 deadline 且未作答 | **不回收，按年龄更不回收**（含 Core 侧投递结果 `unknown`、含没有时间戳的旧记录）。Core 没有 deadline 的问题一直 `unresolved`，多老的答案它都还会接受；按年龄删记录等于把这题永久变成不可答 |
| 未作答记录达到 `PendingMax=64` | 新问题**发送前**直接拒绝（`amg_ask` 返回 `pending_full`，`Dispatched=false`，Core 可安全重试/放弃），不会让文档长过存储上限后所有提问一起失败 |

**已知限制**：App scope 只能看到 `Publish` / `Store`，看不到 Session 生命周期，所以「Session 已结束、问题永不作答」无法主动对账，那条记录会一直占一个位置（这正是上表「不回收」的代价）。选择这个代价是因为另一种做法——按年龄删——会让 Core 仍接受、用户仍能给出的答案永久丢失。占满 64 条后新提问在发送前被明确拒绝；容量只会因「被作答」「deadline 到期」「Core 明确没发出去（`Remove`）」而释放。如果这种情况反复出现，该查的是提问方为什么大量问题无人回答，而不是让渠道替它猜。

## 本机器人身份（`mentions_bot` 的唯一判定）

平台的事件只说明「某个机器人被 @ 了」，不会说「这就是你」。本插件因此只认两种证据：

1. 运维显式声明的 `lark/bot_open_id`（`LARK_BOT_OPEN_ID`，`ou_` 开头）；
2. 否则在激活时用 tenant_access_token 调官方 `GET /open-api/bot/v3/info`，取本应用机器人的 `open_id` 并缓存；失败按 30s 间隔重试。

群消息只有**被 @ 者的 open_id 与上述身份完全相等**才算 `message.mention`；解析不出身份时群里的 @ 一律不算（宁可少唤醒一次，也不能因为别的机器人被 @ 就冷启动会话），单聊不受影响。日志会写明「identity unresolved」，修法是声明 `lark/bot_open_id`。

## 真实限制（必须知道）

1. **集群/多消费者分流**：同一个飞书应用只要还有别的消费者（另一台 AMG、`lark-cli event consume`），长连接事件会被随机分给其中一个。必须用**专用**企业自建应用。
2. **断线不补拉**：SDK 负责重连（无限重试 + 抖动），但断线期间平台已投递的事件不会补发；本插件不实现补拉。连接状态只写 `conn.status` 文档与 stderr，绝不因此发布事件。
3. **3 秒确认窗口**：Core 慢时平台会重推；去重靠 `dedup_key`。若 Core 长时间不可用，平台重推耗尽后该事件丢失；已发出的问题随后按到期变为 `expired`。
4. **身份解析失败**：见上节；这是有意的 fail-closed，代价是群里的 @ 不唤醒。
5. **线程问题的会话校验**：`thread:` 提问的会话 ID 取自平台回复体；平台未返回时只能按线程根匹配，此时同线程内任何会话都不再额外校验会话 ID。
6. **旁听范围取决于租户审批**：全量群消息需要 `im:message.group_msg`（敏感权限，需管理员批准）。没有该权限时插件仍可用，但只能收到 @ 与单聊。
7. **单问题并发**：同一提问会话同时只能有一个未结问题（Core 规则），第二个 `amg_ask` 会被拒绝。
8. **只写问题卡片与会话线程**：本插件不声明 behaviors；唯一的工具是 `lark_thread_open`，它只写「owner 单聊里的这条线程」（首条消息、状态卡片、状态更新）。其他任意回复仍由 Agent 自己用 lark-cli/MCP 完成，AMG 不代持那部分写权限。
9. **卡片回调版本**：只用新版 `card.action.trigger`（旧版「消息卡片回传交互」不支持长连接）。
10. **`source.verified=false`**：长连接没有可校验的签名；不要把渠道事件当作可信入站。

## 需要开通的权限与平台配置

- 事件订阅方式：**长连接**；订阅事件 `im.message.receive_v1`、回调 `card.action.trigger`，并已发版。
- 权限：`im:message`（发送/回复/更新卡片）、`im:message.p2p_msg:readonly`、群 @ 读取；旁听另需 `im:message.group_msg`（审批）。
- 应用已启用机器人，并被拉进测试群；`bot/v3/info` 需要 tenant_access_token（`im:chat` 相关基础权限随应用默认即可）。
- `lark_thread_open` 要往**人类单聊**里发消息：`lark/owner_open_id` 指向的人必须在应用可用范围内（否则发送以业务码被拒，工具明确报错），并且应用具备单聊发送能力。

## 验收状态

**已实现并验证（本轮实际执行）**：

```bash
cd examples/plugins/channels && go test ./...          # 单元 + 端到端（本 module 全部测试）
cd ../.. && make check                                  # 根检查，含 check-channels
```

端到端套件（`acceptance_test.go` + `harness_test.go`）跑的是**真实网关组合**（真实 plugin registry、Core、`amg_ask` 工具边界 + 真实插件进程 + 真实官方 SDK）对着 `internal/fakelark` 假平台，覆盖：

- @ 本机器人 → `message.mention` → `new-session` 订阅花掉**恰好一次** Runtime 创建请求 → Harness 按 trigger 登记后 trigger 为 `started` 且指向该 AMG Session → 该会话 `amg_open` 读回 `data.text` / `message_id` / `mentions_bot`；
- @ 别的机器人、未 @ 的群消息：只存事件、只有红点、无通知、不花启动额度；
- 同一帧重推：ack 后只存一条、不再启动；
- `amg_ask` → 假平台收到**恰好一次** interactive 卡片且 `uuid == correlation` → 卡片点击作答 → 状态 `answered`、`answer_event_id` 指向 `question.answered`、提请会话收到强制通知；
- 线程提问 → 平台收到 thread reply（`reply_in_thread`、`uuid == correlation`）→ 不命中选项的线程回复只是 `thread.reply` → 命中选项的回复成为答案并记录作答人；
- 错误 correlation / 错误会话 / 错误卡片 / 越界选项：都只落成无 correlation 的 `card.action`，问题保持可答；
- 写出后断连：状态 `unknown`，平台侧请求数恒为 1（不重发）；
- 真实插件进程的 stdout 逐行都是 JSON-RPC 2.0 帧，stdout/stderr、落库事件、发往平台的卡片里 App Secret 命中 0 次。
- `lark_thread_open`（单元 + 假平台，本轮新增）：首调 = 一条文本 + 一张线程内状态卡片 + lane 落盘 + `in-session` 订阅（频道为该线程）；再调 = 追加到线程且 `reused=true`，不开第二条；无 owner、空 content、记录已满（`lane_store_full`）都在写平台前拒绝；事实读不到时卡片渲染 `unknown`；
- 状态看护（本轮新增）：状态变化才 patch M1 并写 `rendered`，未变化不重复 patch；patch 被拒后 `rendered` 不变、下一轮成功才落盘；`ended` 先 patch 再关 lane；卡片点击作答与真人线程回复都带该 Session 的 lane 频道。

**未验证（不得当成通过）**：

- **真实飞书平台（L2）：blocked**。需要专用企业自建应用（app_id/app_secret）、上述权限审批、含该 bot 的测试群与真人点卡片/线程回复，且该应用上没有其他消费者。这些都不具备，本轮没有连过真实租户。
- 断线重连后的行为只由 SDK 保证，本轮验收未构造「断线期间事件」；平台本身也不补发。
- 打包形态（预编译二进制）未做；当前安装走 `go run .`。
- `lark_thread_open` 与状态卡片的**真实平台行为**（`reply_in_thread` 返回的 `thread_id`、`PATCH /im/v1/messages/{id}` 的权限与 30KB 上限）只在假平台验证过；L2 未连通前不得认为真实租户可用。
- 状态看护是**轮询对账**（5s），不基于 `SubscribeSessionFacts` 通知；延迟上限就是一个轮询周期，且 App 停用期间没有对账，重新激活后一轮内自愈。

## 测试基建说明

`fakelark` 实现三类端点：`/callback/ws/endpoint`（bootstrap）、`/ws`（SDK `ws.Frame` pbbp2 事件帧 + ack）、`auth/v3/tenant_access_token/internal`、`/open-apis/bot/v3/info`、`im/v1/messages` 与 `…/reply`（记录 `uuid`、调用次数、是否线程回复；回包含 `chat_id`，线程回复另含确定性的 `thread_id`）、`PATCH /open-apis/im/v1/messages/{id}`（记录被更新的卡片内容）。发送失败有五种模式：业务拒绝、500、写出后断连、成功但无 message_id、token 拒绝。

`plugintap` 把插件进程的 stdout/stderr 各复制一份到文件后再转发；验收据此断言「网关看到的 stdout 只有协议帧」和「凭据不落任何流」。它只是测试支持，不参与安装。
