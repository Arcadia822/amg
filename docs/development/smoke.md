# AMG 黑盒 smoke 验证

2026-10-24 本轮在隔离实例执行完整 Tern 本机烟测，取得 **95 pass / 0 fail / 0 skip**，包括 Runtime 创建真实 OMP 会话、`amg_open` 与五入参 `amg_send` 回复、Inbox 权限、CLI 与两种 MCP。最终 API 审查修正后另跑消息与 MCP 场景，取得 **13 pass / 0 fail / 0 skip**；`make check` 通过。证据保存在本机 `workspace/tmp/amg-design-20261024/evidence/full-runtime-smoke/` 与 `post-review-smoke/`，不构成其他机器运行保证。

OMP 实际二进制和 pi 实际 SDK 的弱提示验证分别通过五项检查，使用本地可观测 provider 边界证明后台检查不产生模型请求、提示只进入正常轮次且不写持久历史。Claude Code 采用现有认证与最小工具许可完成真实模型 MCP 往返。远端 `host-c1`、`box-c1` 与 Herdr 的实际扩展加载未在本轮重验，15 分钟 MCP 闲置回收仅核对 SDK 与配置，未等待到期触发。下方 2026-10-16 的 Herdr 与远端结果保留为历史证据。

## 入口与路径

| 用途                     | 路径                                                                               |
| ---------------------- | -------------------------------------------------------------------------------- |
| smoke 程序（唯一新增 Go 文件）   | `scripts/smoke.go`                                                               |
| 本文档                    | `docs/development/smoke.md`                                                      |
| make 目标（已存在）           | `make smoke` → `go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --runtime-plugin examples/plugins/tern_runtime` |
| JSON 证据与日志（gitignored） | `.amg/logs/smoke-results.json`、`.amg/logs/gateway.log`、`.amg/logs/omp-sessions/` |

网络依赖：仅标准库 + 已在 `go.mod` 的 `github.com/modelcontextprotocol/go-sdk v1.8.0`（用于 stdio/remote MCP 客户端）与 `github.com/santhosh-tekuri/jsonschema/v6`（用真实 JSON Schema 校验器验证对外发布的工具 schema）；不引入新模块依赖。脚本只读 `internal/model` 的操作符表，把「发布的 filters schema 与运行时接受同一组操作符」写成断言，不再复制第二份操作符清单。

## 运行方式

完整 smoke 使用**显式选择的已注册 Runtime** 和真实 OMP。选择哪个提供方由 `--runtime-plugin`（或仅给出 `--runtime-id` 时由其声明该 ID 的插件）决定；脚本自身不启动任何原生服务，也不再要求 Herdr server，`make smoke` 与下面的命令都不需要 `herdr` 可执行文件或 `AMG_HERDR_SESSION`。Tern 提供方的原生前提见 [Tern Runtime 的说明](../../examples/plugins/tern_runtime/README.md)：每个目标需要可用的 `tern` CLI 与应答 `tern ls --json` 的 Tern 服务，远端目标需要可用的 ssh 别名、非交互登录与该主机可达的网关地址，本机需要运行 Tern 窗口（用户入口是本机 `tern ctl session switch`，需要窗口控制端点）。

```sh
make build
go run ./scripts/smoke.go \
  --gateway-bin ./bin/amg --repo . \
  --evidence-dir .amg/logs/verify-amg/full-smoke \
  --runtime-plugin examples/plugins/tern_runtime \
  --runtime-harness omp \
  --runtime-id tern-local
# 需要让本轮不留下原生会话时追加 --end-runtime-sessions。
```

可选参数：

| 参数 | 默认 | 作用 |
| --- | --- | --- |
| `--evidence-dir DIR` | `<repo>/.amg/logs` | JSON 证据与日志目录 |
| `--keep-temp` | 关 | 保留临时目录而非删除 |
| `--omp-timeout DURATION` | `240s` | 等待真实 OMP 会话登记并读取事件的上限 |
| `--runtime-plugin DIR` | 无（取 `<repo>/examples/plugins` 下第一个声明 `runtimes[]` 的插件；给出 `--runtime-id` 时改取声明该 ID 的插件） | 本次运行使用的 Runtime 提供方插件目录 |
| `--runtime-id ID` | 无（取所选插件中首个本机目标 ID：`local` 或形如 `*-local` / `*_local`；无此类 ID 时取首个声明目标） | 本次运行显式指定的 Runtime ID，如 `tern-local`；显式给出但未被所选插件声明时显式失败并列出可用 ID |
| `--runtime-harness NAME` | `omp` | Runtime 在其原生会话内启动的 Harness；必须在该 Runtime 的声明内 |
| `--runtime-evidence-dir DIR` | 无 | 目标 Runtime 写出的 Harness 证据日志目录，与 `<data-dir>/sessions` 一并读取 |
| `--end-runtime-sessions` | 关 | 在本轮创建检查结束后结束网关侧会话登记；当入口能命名原生会话时（按 Runtime 引用的 target/session 归属校验通过）一并结束该原生会话，否则交由提供方保留。默认保留本轮原生会话以供交互取证 |

`--runtime-plugin` 也可指向 Herdr 提供方（`examples/plugins/herdr_runtime`）；Herdr 与 Tern 都是独立可选插件，二者互不依赖，脚本不偏向任何一方。Herdr 自身的会话命名与原生前提见 [Herdr Runtime 的说明](../../examples/plugins/herdr_runtime/README.md)。

程序使用 `os.MkdirTemp` 创建隔离目录，网关监听 `127.0.0.1:0`。结束时回收网关及插件进程；Runtime 创建的原生会话由 Runtime 承载，不随网关退出而终止，需要清理时由验收方按 Runtime 提供方的说明处理（或加 `--end-runtime-sessions` 结束本轮创建的会话）。

## 前置条件（缺失即显式失败，不伪造通过）

| 前置                                                               | 影响的检查                                                              | 缺失时报告                             |
| ---------------------------------------------------------------- | ------------------------------------------------------------------ | --------------------------------- |
| `bin/amg`（`make build`）                                          | 全部                                                                 | `serve.binary` 失败并给出 `make build` |
| `omp` 在 Runtime 目标的 PATH 中且已完成认证 | `trigger.runtime_real_session_launch`、`trigger.runtime_amg_open_receipt`、模型回信及初始输入检查 | 显式失败并记录缺失条件 |
| 已注册的 Runtime 提供方插件（`--runtime-plugin`，默认 `make smoke` 选择 `examples/plugins/tern_runtime`）及其目标可达：目标的 Tern 服务应答 `tern ls --json`，远端目标的 ssh 别名可用且该主机可达网关，本机运行 Tern 窗口（用户入口 `tern ctl session switch` 需要窗口控制端点） | Runtime 注册、真实创建、入口与模型回信检查 | 目标原生服务不可达、目标未注册或入口不可用时显式失败；脚本不启动任何原生服务 |
| `extensions/omp/index.ts` | 运行时登记、AMG 工具和输入接入 | 扩展缺失时显式失败 |
| `go` 工具链                                                         | 外部插件（`go run main.go`）                                             | 插件检查失败并给出前置                       |
| `examples/plugins/sentry_app`、`examples/plugins/slack_forwarder` | `plugin.*`                                                         | 失败并给出仓库路径前置                       |
| `web/`                                                           | 不阻塞（UI 由 M2 走查负责）                                                  | 仅记录在 `env.inventory` 证据           |

`env.inventory` 检查把上述每一项的实际路径/缺失原因写进报告，便于定位阻塞。

## OMP 受控指令（不改用户工作区）

`new-session` 订阅触发真实 OMP 时，初始输入只包含模板概要、Event ID 与订阅 instruction。smoke 使用如下 instruction（见 `ompInstruction`）：

> 受控验证：不要修改任何文件，不要运行任何命令，不要写入用户工作区，只做下面两步。第一步必须真实调用 amg_open 工具，event_id 使用上文给出的 Event ID，并确认返回的 state.seen 为 true；第二步调用 amg_send 工具，format 为 amg.message.v1，content 为 amg-omp-ack，target 为 `<session A>`；随后直接结束本轮并停止。

OMP 进程以 `--cwd <临时 omp-workspace>` 启动（`amg serve` 传入的 workspace 为临时目录），因此不触达用户工作区。`trigger.runtime_real_session_launch` 只有在触发产生 `started`、权威 session UUID 在 `/api/v1/subscribers` 可见、且完整 evidence 日志（整文件读取，不做 tail 截断）中能找到 `INITIAL_PROMPT_ELEMENTS`、Event ID 与 instruction 三要素时才通过，其中首轮输入由 `trigger.runtime_initial_prompt_evidence` 独立核对；`trigger.runtime_amg_open_receipt` 只有在被启动会话对该事件 `state.seen=true`（即扩展内 `amg_open` 真实成功）时才通过——**仅 `started` 不算通过**。`trigger.runtime_agent_reply`（amg-omp-ack 直达消息）仍为可选旁证：脚本在受控结束前等 30s 窗口观察它，不影响必需证据。会话随后由 `POST /api/v1/sessions/{id}/end` 受控结束。

## 覆盖的命名检查

启动与前置：`serve.startup`、`serve.binary`、`env.inventory`、`config.subscriptions_loaded`。

CLI：`cli.session_register_end`、`cli.agent_set`、`cli.subscription_put_delete`、`cli.tool_call_matches_other_transports`。

会话与隔离（M1）：`session.register_independent_sessions`、`session.reregister_conflicts_rejected`、`subscription.notify_versus_silent`、`isolation.badges_independent`、`isolation.notifications_independent`、`notification.replacement_retains_events`、`detail.readonly_versus_amg_open`、`open.projection_and_character_paging`、`clear.targets_separated`、`message.direct_cross_session`、`message.removed_targets_refused`、`message.schema_strict_refusal`、`message.business_kv_and_large_int_lossless`、`message.operation_id_dedup_and_repeat`、`message.target_inbox_resolution`、`lifecycle.reconnect_retains_history`、`lifecycle.end_invalidates_subscriptions`、`dedup.repeat_delivery_stable`、`retention.exclusive_window`、`retention.read_does_not_extend`、`retention.redelivery_does_not_retime`。

`open.projection_and_character_paging` 按 `has_more`/`next_offset` 遍历全部页（投影含非 ASCII 正文），要求逐页拼接与完整投影逐 rune 相等，并校验页数、末页 `has_more=false` 与非法 `offset`/未知字段被拒。

入站、Schema 与目录（M1/M4）：`webhook.github_original_body_headers`、`webhook.linear_original_body_headers`、`unrecognized.staging_no_claim`、`unrecognized.staging_non_json`、`catalog.declared_apps_and_schemas`、`schema.accept_valid_enum`、`schema.subscribe_rejects_invalid_condition`、`schema.subscribe_input_contract`、`schema.send_input_contract`、`schema.catalog_refresh_on_install`、`catalog.template_expand_exact_match`、`catalog.template_missing_param_rejected`、`catalog.validate_template_conditions_exclusive`、`filter.template_exact_matching`、`filter.number_precision_strict`。

模板检查不硬编码任何模板 id、参数路径或取值：先 `amg_catalog` 读取声明，按声明参数的类型/路径后缀构造参数值（`full_name`→`arcadia/amg`、`team.key`→`TACO` 等），再校验展开结果与声明逐条一致、无 `{{...}}` 残留、参数值确已代入。`filter.template_exact_matching` 自行挑选能区分「同仓库/异仓库」两个 payload 的声明模板；若目录中不存在这样的模板，记为失败并附目录声明，不伪造 fallback 模板。

传输（M1）：`sse.data_frames`、`mcp.remote_initialize_tools_list_call`、`mcp.stdio_initialize_tools_list_call`。

外部插件（M4）：`plugin.sentry_install_and_recognize`、`plugin.sentry_schema_governs_conditions`、`plugin.sentry_issue_lifecycle`、`plugin.sentry_actor_identity_filter`、`plugin.slack_forward_captures_summary`、`plugin.slack_failure_preserves_core_state`、`plugin.slack_failure_visible_in_detail`、`plugin.lifecycle_disable_history_preserved`、`plugin.lifecycle_uninstall_history_preserved`。

Sentry 四项都用官方 issue Webhook 形状（`action` + `data.issue` + `installation`，`Sentry-Hook-Resource: issue`，并带 `Sentry-Delivery` 投递标识）驱动，payload 是脚本手写的请求，不代表真实 Sentry 投递：`plugin.sentry_install_and_recognize` 校验 CLI 安装、`issue.created` 映射、merge key 锚定 issue id 且 `source.verified` 未声称验证；`plugin.sentry_schema_governs_conditions` 用 `amg_validate` 校验 eq/in/exists/gte/lte/prefix 的接受与类型拒绝，并校验 `data.actor.id` 的 `string|integer` 联合（数字用户 id 与字符串应用 id 都接受，布尔拒绝）；`plugin.sentry_issue_lifecycle` 用带 `prefix`/`gte` 过滤的 notify 订阅跑完 created→regressed→resolved→重开→再解决：被 `gte` 排除的事件不产生通知，同一投递重放（同一 `Sentry-Delivery`）得到同一事件 id，回归、重开与第二次解决（与第一次解决 payload 完全相同）是三个独立事件并依次替换通知；`plugin.sentry_actor_identity_filter` 证明数字 actor id 的 `eq 42` 只命中数字 actor 事件、字符串 `"42"` 不命中，且 `data.actor.id` 上 `gte 42`（整数）与 `gte 42.5`（小数）在发布 schema 与运行期得到一致结论。

入站、Schema 与目录（M1/M4）：`webhook.github_original_body_headers`、`webhook.linear_original_body_headers`、`webhook.unsigned_accepted`、`webhook.bad_signature_accepted`、`unrecognized.staging_no_claim`、`unrecognized.staging_non_json`、`catalog.declared_apps_and_schemas`、`schema.accept_valid_enum`、`schema.subscribe_rejects_invalid_condition`、`schema.subscribe_input_contract`、`schema.send_input_contract`、`schema.catalog_refresh_on_install`、`catalog.template_expand_exact_match`、`catalog.template_missing_param_rejected`、`catalog.validate_template_conditions_exclusive`、`filter.template_exact_matching`、`filter.number_precision_strict`。

统一订阅与 Runtime（触发侧）：`subscription.unified_wire_shape`、`subscription.defaults_in_session_silent`、`subscription.new_session_notify_true_notified`、`subscription.new_session_notify_false_silent`、`subscription.discovery_by_owner`、`subscription.invalid_setup_rejected`、`subscription.plugin_binding_bounds_setup`、`subscription.setup_snapshot_immutable`、`subscription.ended_caller_cannot_manage`、`subscription.cancel_owner_checks`、`subscription.cancel_does_not_stop_started_session`、`subscription.tool_new_session_survives_creator_end`、`subscription.unregistered_runtime_rejected_at_creation`、`runtime.registered_target`、`runtime.directory_matches_tool`、`trigger.unavailable_runtime_explicit_failure`、`trigger.runtime_real_session_launch`、`trigger.runtime_initial_prompt_evidence`、`trigger.runtime_entry_local_display`、`trigger.runtime_amg_open_receipt`、`trigger.runtime_agent_reply`、`trigger.runtime_no_repeat_same_event`。

Inbox 与凭据（本轮新增）：`inbox.create_returns_key`、`inbox.address_is_a_filter`、`inbox.discovery_secret_free`、`inbox.subscribe_requires_bearer`、`inbox.no_token_tool_parameter`、`inbox.multiple_receivers_and_token_denial`、`inbox.external_publish_delivered`、`inbox.duplicate_scoped_per_inbox`、`inbox.open_full_body`、`inbox.history_cursor_pages_with_key`、`inbox.token_never_logged`、`inbox.management_credential_reveal`、`inbox.ended_receiver_new_session`。

默认 Inbox 地址（2026-10-26 新增，场景组 `inbox.default_addresses`）：`inbox.default_addresses_and_reply`、`inbox.default_address_rejects_new_session`。前者登记两个不同 `owner_id` 的会话，向 `session.<receiver>` 发送带 64 位整数的消息，要求准入回执 `reply_to=session.<sender>`、`channel=session.<receiver>`，接收方 `amg_app` 列出该事件、`amg_open` 原样返回 `reply_to` 与该整数数字，接收方再回复 `session.<sender>` 并由发送方 `amg_app` 列出，同时要求 `amg_send` 拒绝 `reply_to` 与 `correlation_id` 参数。后者要求 `amg_subscriptions` 列出 `session.<receiver>` 与 `agent.<receiverOwner>` 两条规则，并要求在该默认地址上 `mode=new-session` 被拒绝。

渠道提问（2026-10-26 新增，场景组 `channel.ask`）：`ask.answer_chain_wait_open`、`ask.operation_replay_and_conflict`、`ask.refusal_cleans_up`、`ask.expired_readable_fact`、`ask.unknown_outcome_never_resent`。这组检查安装仓库内的 owned 渠道进程（`internal/plugin/testdata/askchannel`，`pkg/plugin` SDK 的 App.Ask 处理器 + 受控目录里的 fake platform transport），因此问题送达、答案回传、拒绝、到期与未知结局全部可从网关外部观察；`amg_ask` 也列入 MCP 工具集断言（`canonicalTools`）。

入站暂存与历史归档（2026-10-26 新增，FAC-23）：`unrecognized.staging_no_claim` 要求未认领 JSON 请求以 `app_id=unrecognized`、`source.verified=false`、`data.reason=no_plugin_claimed` 暂存且原始 JSON 原样保留；`unrecognized.staging_non_json` 要求非 JSON 文本以 `payload_encoding=text` 无损暂存而不是被 4xx 拒绝；`catalog.declared_apps_and_schemas` 要求 github/linear/inbox/unrecognized 存在、退役 `agent_message`/`webhook` 不再出现在 catalog，且 Unrecognized 只声明 in-session 静默交付；`message.removed_targets_refused` 要求 `channel:<name>` 与裸 session ID 被拒、裸 ID 的拒绝信息给出 `session.<id>`。迁移一致性由 `go test ./internal/core -run TestRetiredEventArchiveKeepsFactsReadable` 用真实 Service+JetStream 断言：原事件 ID 可 `amg_open`、真实 channel/type/`data.original`/原始载荷保留、`historical` 未看徽标保留、通知改归属后仍可读、`event_states`/triggers 不变、流已重新发布且二次启动不重复、不产生旧 App 行。

归档可发现性由场景组 `historical.archive` 端到端证明（`--scenario historical.archive` 可单独执行，不依赖 Runtime/OMP）：独立网关先真实入站一条事件（其行索引真实 stream 消息，等价预切换库），停网关后把该行按 pre-cutover 身份改写为 `agent_message`/`direct`，再次启动让启动迁移归档，然后用**原始 event id** 走 HTTP `scope=retained` 列表、HTTP 详情路由与 CLI `amg tool amg_app` 读取；检查 `historical.archive_retained_reads`、`historical.archive_original_envelope`（`app_id=historical`、`data.format=amg.historical.v1`、`data.original` 保留原 app/type/channel、载荷逐字含 `>2^53` 整数）、`historical.archive_cli_retained` 与 `historical.archive_badge_and_restart`（未看事实跟随、退役 App 徽标与行不再存在、退役 id 只保留读授权且枚举为空、第三次启动不再搬动）。

## 状态口径

报告只产生 `pass` 与 `fail`：任何「无法证实」的单项（缺前置、缺证据、窗口内未观测）一律记为 `fail` 并带上原因，`make smoke` 以非零退出；不存在把自己算作通过的 skip。

## 关键行为断言

- 两个独立会话：同一事件各自产生独立红点；`enable-notify=true` 产生通知，`enable-notify=false` 只产生红点且保持静默；清红点不影响他人与通知。
- 只读详情与 `amg_open` 分离：UI 走的 `GET .../events/{id}` 不标已看、不改红点；`amg_open` 标已看并清除该条通知，且不外泄到其它会话。
- 通知替换：同 `merge_key` 的旧通知被替换（旧事件保留且 `notification_replaced=true`），只有最新一条通知。
- 去重：同投递重复入站返回原事件、`received_at` 不变、订阅端状态不变。
- 保留：独立短保留网关（8s）内可读，读取与重复投递都不延长时间，窗口后事件与红点消失。
- Schema：enum 值、类型、未知字段、`in` 数组混合类型、未登记 op 全部拒绝；`exists`/`gte`/`lte`/`prefix` 的接受与类型拒绝由插件 schema 与发布 schema 检查覆盖；`schema.filter_operator_contract` 用真实校验器证明对外发布的 `amg_subscribe` filters 接受运行时全部操作符（数字字段 gte/lte、字符串字段 prefix）、拒绝该字段类型不可满足的操作符与错误 value 形状，并证明发布的 value 是与字段自身类型/枚举求交的结果（`type` 的 prefix 只接受枚举成员，`issue.` 这类非成员被拒）；模板展开的 `{{...}}` 参数被真实替换并做精确匹配；`template_id` 与 `conditions` 互斥；缺参拒绝；`>2^53` 数字严格不塌缩（`9007199254740993` 不匹配事件中的 `9007199254740992`，精确值匹配）。
- 无 App 下游插件：真实 HTTP 转发被本地 httptest 端点捕获并包含事件概要；转发失败（500）不影响入站、红点、通知，且该失败在只读详情的 `behavior_results` 中可见；停用后不再派发；卸载后主机移除、历史事件仍可读，并可重新安装（升级路径）。
- 缺失 Runtime：创建新订阅时拒绝未注册目标；已注册但不可用的目标在匹配时记录可见失败并保留事件，缺 Runtime 的旧快照也不回退网关 runner。
- 审计：`X-AMG-Session-ID` 缺失的工具调用被拒绝；同一事件不重复触发同一规则。
- 消息五入参与 Target 解析：`amg_send` 仅公开 `format`（固定 `"amg.message.v1"`）、`target`、`title`（可选）、`content`、`data`（可选）。模型调用严禁自填 `app`、`channel`、`dedup_key`、`mentions`、`from`，违者严格拒绝（报 400 / error）；系统 `from` 自动从已注册 Session 派生且不可篡改。`target` 支持 `session.<id>` / `agent.<owner>` 默认地址、`inbox.<id>` 或裸资源 ID；`channel:<name>` 与裸 Session ID 随 FAC-23 删除并被拒绝（裸 ID 的拒绝信息给出 `session.<id>`）。
- 操作身份与去重：重试幂等由传输层元信息提供（HTTP 请求头 `Idempotency-Key`、CLI `--operation-id`、MCP `_meta["amg/operation-id"]`），内部按 session ID + operation ID 作用域确定性去重；同内容不同 operation ID 正常产生独立事件，同 operation ID 稳定返回原事件且不重复增加未读；不向模型暴露第六参数。
- 业务数据与大整数保真：`data` 允许包含与系统键同名的业务键（`from`、`target`、`inbox_id`、`mentions` 等），保存在 `event.data.message.data` 下且不覆盖系统层元信息；`>2^53` 的 JSON 大整数无损保留，不经 float64 四舍五入。
- Raw Inbox 公开发布改版：外部 `POST /api/v1/events` 写入 Inbox 事件必须遵循 `format: "amg.message.v1"`，载荷位于 `data.message{title, content, data}`；严禁外部发布者自填顶层系统 `from`（显式 400 拒绝）；旧版扁平写入格式显式 400 拒绝并说明协议要求；无读权限发布者仅返回准入回执，不泄露详情。
- 局部冒烟支持：通过 `--scenario` 参数（如 `--scenario message`、`--scenario transport`、`--scenario inbox` 或 `--scenario message,inbox,transport`）进行局部测试。执行机制自动按依赖图补齐真实直接前置（选 `transport` 包含 CLI 订阅检查并自动运行 `runtime.registered_target` 探测 Runtime 目标，且联动 `catalog.schema`；catalog refresh 会在未安装 sentry 时自动进行 `plugins.install` 完成动态 schema 刷新走查；选 `message` 建立会话/订阅但不强拉 Runtime/OMP；选 `inbox` 自包含运行且不依赖外部会话或 Runtime），不使用 fake pass，默认未指定时执行全量范围，未知 scenario 显式拒绝报错，不可达前置依然真实报告 fail / unconfirmed。

## 证据

报告读取顺序：`.amg/logs/smoke-results.json`（命名结果、`ok`、`missing_prerequisites`）→ `.amg/logs/gateway.log`（服务端日志）→ 检查项 `evidence` 中的原生入口、原生只读命令、`native_transcript` 与错误文本。先等待同一触发的 Harness 登记及 Runtime 完整回执，再由入口对应会话的原生记录定位 JSONL；从第一条 user 记录核对事件、概要及完整指令恰好一次，不扫描工作区或选择最新文件。入口、文件路径与 journal 摘要均不代替真实输入证据。

原生只读取证不绑定某一家 CLI 语法，而是从 Runtime 回执派生，且**按会话实际所属目标建立连接**。Herdr 的入口本身就是可直接复用的原生终端命令（去掉 `ssh -t` 前缀、把交互子命令换成只读子命令）。Tern 的入口对本机与远端统一为**本机 Tern 窗口切换**（`[<本机 tern>, ctl, session, switch, amg-<request_id>]`；远端会话没有 GUI，故不返回 `ssh … tern focus`），所以不能用它反推远端 ssh 前缀：脚本改读会话引用 `tern://<runtime id>/session/<会话名>/block/<block id>`，其权威取值是 `tern-local` / `tern-host-c1` / `tern-box-c1`，据此映射到本机或对应主机后连接——本机用本机 Tern，远端用该主机自己的 Tern CLI 经其 ssh 别名——执行 `tern inspect --json`（`inspect` 不接受目标参数，需按原生会话 / block id 在返回树中筛选），并校验入口显示的会话名与引用里的会话名一致（由 `trigger.runtime_entry_local_display` 验证入口程序可执行且能切换到该引用所指的会话；入口本身是控制命令，在非 Tern 窗格运行会报告自己的连接错误，harness 验证其命令形状与可执行性，不断言真实开窗）；随后提取该 pane 的 `omp_session_file`，本机直接读取、远端以 `ssh <host> cat <path>` 读取转录本 JSONL，不用终端 ANSI 文本代替首轮工具执行证明。检查项证据键包含 `native_read_command`、`native_get_command`、`native_agent`、`native_shape` 与 `native_transcript`。默认本轮创建的原生会话由 Runtime 继续拥有并被记录为保留项；`--end-runtime-sessions` 结束时同时结束网关登记，并在入口能命名原生会话、且引用归属校验通过时于**所属主机**结束该原生会话（`tern kill session amg-<request_id> --json`），清理结果记录在 `native-runtime-ends.json`，绝不触碰既有原生服务器与用户自己的会话。

## 最近一次真实运行（上一轮，协调者执行，照录）

| 时间   | 结果                            | 说明                                                                                      |
| ---- | ----------------------------- | --------------------------------------------------------------------------------------- |
| 上一轮整轮（2026-10-13，统一订阅协议之前） | **56 pass / 0 fail / 0 skip** | 主树 make check、make smoke、make mac 全部退出 0。CLI/HTTP 严格比较、ended 不可复活、分页、保留、外部插件与真实 OMP 均通过 |

以下 2026-10-13 的记录仅说明上一轮实现。统一订阅协议、工具参数（`app` / `mode` / `filters` / `enable-notify` / `new-session-setup`）、订阅发现与归属、创建快照、不关闭新会话初始输入的通知开关，以及旧库迁移，均已由本文末的当轮报告覆盖。

上一轮最终真实 OMP：session `01a134c5-6f92-71f1-be22-d5efcea43017`，event `evt_09c51827fa214776b25cadef`。权威登记与概要/ID/指令初始输入、模型内 amg_open 置 seen=true、amg_send 回信及同事件不重复触发全部通过。

验收收尾修正：ended 再登记按契约期待拒绝而非复活；投影分页按请求路径核对 fixture 值。CLI/HTTP 应用列表差异根因为 core Apps 遍历 map 的顺序不稳定，产品已按 App.ID 升序返回；脚本保留严格 JSON 比较，未重排或弱化断言。独立真实网关连续 12 次读取顺序一致，SIGTERM 退出码 0。

`lifecycle.end_invalidates_subscriptions` 的口径：显式结束使该会话自己的 `in-session` 订阅失效并停止新接收，`new-session` 订阅不受影响；被结束的 id **不可复活**（重新注册返回 HTTP 400，拒绝文本点明 ended），其历史仍按保留期可读；需要新会话时必须使用新 id。

## 不在本脚本范围

M2 真实浏览器与 Mac 原生走查、M3 八个 Harness 的能力记录，由各自 owner 的走查/证据负责；本脚本只覆盖其后端可观测链路与真实 OMP 触发侧。

## 当轮真实验收（2026-10-16，Herdr 临时适配）

当轮证据目录为仓库下 `.amg/logs/verify-amg/inbox-runtime-1792062490154/`，表内文件名均相对此目录。

| 验证 | 结果 | 证据 |
| --- | --- | --- |
| `make check` | 退出 0；构建、vet、全部 Go 包通过 | `final-make-check.json` |
| 完整 `make smoke` | `ok=true`；89 pass / 0 fail / 0 skip；67.888 秒 | `final-smoke.json`、`final-smoke.command.log` |
| `make mac` | 退出 0；`dist/AMG.app` 打包与 ad-hoc 签名完成 | `final-make-check.json` |
| Inbox HTTP、CLI、MCP 与管理隔离 | 40 项全部通过 | `inbox-transports/report.json` |
| 独立程序投递与原会话继续 | 空闲唤醒、忙时串行 follow-up、断连不补投、鉴权分页补取、去重、新会话显式接管全部通过 | `coordinator-journey-current.json` |
| 旧状态迁移 | 8 种已读组合按并集迁移；旧快照缺 Runtime 的历史保留与未来匹配失败通过 | `upgrade/migration-report.json` |
| 本机、host-c1、box-c1 Runtime | local D、host-c1 V6、box-c1 V8 全旅程通过；首轮零人工输入、真实读报告计算、返回入口交互、去重、取消后存活 | `final-runtime-matrix.json` |
| Web 与 Mac 管理凭据 | 真实 Native bridge、token 隐藏与锁定、管理权限不冒充接收权限通过 | `native-mac-proof/acceptance-after-fix.json`、`ui-credential-containment-after.json` |
| Web 精确载荷、分页与复制 | 原始大整数/小数不塌缩；38 条事件跨页无重复；普通 HTTP 复制经真实系统剪贴板回读与 argv 核对 | `ui-resource-pagination-detail-clear-after.json`、`final-ui-pagination-and-entry-proof.json`、`http-clipboard-after.json` |
| 独立审查与修复闭环 | 29 项全部具有执行验证；剪贴板补充审查无阻塞 | `final-review-ledger.json` |

失败基线保留：完整 smoke 先前的 85/4 位于 `final-smoke-before-file-evidence-adaptation.json`；86/3 位于仓库 `.amg/logs/smoke-results.trigger-receipt-race-baseline-1792062490154.json`。后者是验收提前采到 `started` 但 Runtime 回执尚未返回，并非 Core 丢回执；修复只在原时限内等待同一触发的两个独立事实，没有重发创建或弱化断言。

最终 smoke 的外层 MCP 接收曾超时，同一命令继续完成并写出成功报告及终结日志；shell 退出码未直接回传，审计中仅据成功路径推定，不冒充直接观测。专用 smoke server `amg-smoke-final-1792062490154` 已关闭并观察到退出 0；三机交互验收的 `amg-v-1792062490154` 原生会话与早前失败基线保留，验收方自己的 attach 和浏览器已清理。
当轮（2026-10-16）历史记录中曾采用 Herdr 作为执行目标（89 pass）；Herdr 与 Tern 都是独立可选插件，Core 不依赖任一具体 Runtime，历史 Herdr 结果不可直接作为 Tern 插件的通过结论。

## 本轮真实验收：Tern Runtime Provider（2026-10-16）

Tern 提供方（`examples/plugins/tern_runtime`）当前分项验收如下，实测日志存放在仓库 `.amg/logs/verify-amg/tern-runtime-1792131945449/`（注：`.amg/logs/` 为 gitignored 本地证据）：

1. **Inbox 机制与跨会话接续（已通过）**：
   - 协调者会话 `01a14377-c75a-70f0-b89c-71186df9139b` 成功接收本机、`host-c1` 与 `box-c1` 独立 program worker 退出后 post 的报告。
   - 空闲唤醒（`idle-local-result.json`、`idle-host-c1-result.json`、`idle-box-c1-result.json`）读取报告并计算。
   - 忙时串行 3 条 follow-up 均排队处理（`busy-start-result.json`、`busy-followup-result.json`、`busy-followup-box-result.json`）。
   - 断连漏通知不自发注入，手动鉴权游标分页补取保留历史且不触发模型（`reconnect-no-spontaneous-turn.json`、`reconnect-manual-retained-pages.json`）。
   - `dedup_key` 重复投递保留原事件及原时间（`duplicate-original-preserved.json`）。
   - 旧协调者结束后，新会话 `01a1438f-ec16-7141-afbe-28fdaa4fcf86` 携外部 token 经普通 `amg_subscribe` 成功接管 Inbox `inb_903736f6de5c6c3f`，旧会话未被复活（`takeover-result-and-bindings.json`）。
   - 两个协调者会话均完成显式清理（`coordinators-ended.json`）。
2. **本机 Runtime 托管与交互（`tern-local`，已通过）**：
   - `new-session` 订阅，创建者提前结束；外部事件触发 Tern 创建权威会话 `01a143bb-641c-733b-8fbc-ab3822b605e8`。
   - 模型内真实调用 `amg_open` 恰好一次，读取 report 计算 count=17, sum=153 且 sha256 吻合。
   - 用户入口 `[tern, ctl, session, switch, amg-...]` 真实可用，捕获原生 GUI 截图（`runtime-local-native-current.png`）。
   - 返回入口交互计算 sum+41=194 并保留上下文记忆（`runtime-local-verified.json`）。取消订阅后会话继续运行。
3. **Runtime 缺失/不可用显式失败（已通过）**：
   - 停用 provider 后触发事件 `evt_9974b7ad9c75b1b0d70c8b0b`，显式记录错误 `runtime not registered by any enabled plugin`，原事件保留且 `seen=false`（`runtime-unavailable-verified.json`）。
4. **远端 Runtime：`host-c1`（已通过）**：
   - 首次尝试因 host-c1 存在 models 配置但阻塞在首次交互 setup wizard 失败；修复方式为本次 launch 默认使用单次启动环境变量 `OMP_SKIP_SETUP=1`（仅作用于该次 launch 进程，不修改用户全局 config/auth），首次失败留档（`runtime-host-c1-attempt-1.json`）并按精确 ID 清理（`runtime-host-c1-attempt-1-cleanup.json`）。
   - 最终会话 `01a143dc-d0d4-7343-8582-3d6811d68998`，引用 `tern://tern-host-c1/session/amg-rtreq_a87839061dfa67fe5285ed80/block/1490353651715`：初始 event/summary/instruction 各恰一次；真实 `amg_open` 一次（OMP 记录的 deferred write `xd://amg_open`）且回执 `state.seen=true`；模型真实读取 report 计算 count=19、sum=190 且 sha256 匹配；返回 `ctl session switch` 入口在本机 GUI 实际打开（截图 `runtime-host-c1-final-native-owned.png`）；同一会话后续交互得 sum+41=231 并记住原事件。
   - 汇总证据：`runtime-host-c1-final-verified.json`、`runtime-host-c1-final-interactive-result.json`、`runtime-host-c1-final-native-owned.png`。
5. **远端 Runtime：`box-c1`（已通过）**：
   - 运行环境与前提解决：box-c1 在 Bun 1.4.2 下，IPv6 转发需 `NO_PROXY` 补齐 `[::1]`，私有 manifest 补齐后 HTTP 转发与 14 tools schema 拉取正常（HTTP 200）；针对机器旧版 OMP（v18.1.16）无 TSP（`inspect.omp_session_file` 恒为 null）的关键限制，从本机官方 Tern cache 完整传输 194,405,408 字节私有标准 OMP 18.11.1 二进制并校验 SHA256 一致（证据 `box-isolated-omp.json`），完全未改动主机全局环境（18.1.16/config/auth 保留）；旧版无 TSP 限制明确记录为环境部署前提。
   - 最终验证会话：`01a14424-7628-7282-8041-70997e0620dc`，引用 `tern://tern-box-c1/session/amg-rtreq_d50594501684a487ffb07ddf/block/4406636445699`；`inspect.omp_session_file` 真实对应同一 JSONL UUID；event/summary/instruction 各恰一次；真实 `amg_open` 恰一次且 `state.seen=true`；报告 count=23、sum=276 且 sha256 匹配。
   - 真实 UI 交互与故障重试：同会话经本机真实 Tern UI 通过 `ctl type`（JSON quoted 指令）+ `key Enter` 交互，JSONL 记录第二条 user exact 一次，value=317、nonce 与 original_event_id 全匹配，`amg_open` 仍仅 1 次；中间模型代理 R4 退出引发 ECONNREFUSED，R5 恢复同端口后原 OMP 自动重试成功，未重启会话且未重发用户消息；Native 截图通过激活 Tern 窗口并 `ctl wait 0.2` 等待真实 present 后由 screencapture 捕获（肉眼确认完整 317 与 `INTERACTION_READY_box-c1`）；恢复用户最新 selection；首次失败留档（`runtime-box-c1-attempt-1.json`）与连接失败留档完整保留。
   - 汇总证据：`runtime-box-c1-final-verified.json`、`runtime-box-c1-final-interaction.json`、`runtime-box-c1-final-entry-interaction.json`、`runtime-box-c1-final-native-transcript.jsonl`、`runtime-box-c1-final-native-owned.png`、`box-isolated-omp.json`。
6. **最终 Check 与 Smoke（已通过）**：
   - **`make check`**：退出码 0，Go build、vet、全部模块单元测试及 `amg-mac` 桌面打包全部通过；证据见 `final-make-check-after.json` 与 `final-make-check-after.log`。
   - **真实 Tern `make smoke`**：在修复确定性通知 barrier 时序问题后，完整真实运行取得 **90 pass / 0 fail / 0 skip**（`--end-runtime-sessions` 启用），全量报告见 `full-smoke-final/smoke-results.json`。（注：首回因 barrier 时序导致的 89 pass / 1 fail / 0 skip 留存在 `full-smoke/` 留作历史，不混淆为最终结果）。
   - **身份恢复回归（Red-Green 验证）**：隔离当前源码去除 `RecordDispatchedIdentity` 时，系统将 `created` 误认为异 block 并失败；修复版执行相同测试退出 0，双向证据见 `receipt-identity-red-green.json`。此前暴露的 4.5MiB 帧 broken pipe 与子进程退出泄漏 red 回归基线见 `rpc-regression-before.json`。
7. **清理边界、原生界面交付与当前实时传输状态（已完成；当前 Box 转发未恢复独立记录）**：
   - **历史测试清理**：3 机已完成的测试会话及其独占 launch 材料均已精确清理（`runtime-box-c1-cleanup.json`、`coordinators-ended.json` 等）；未再使用的本机 regression/control/wrapper 脚手架和 box 旧的隔离兼容目录已全数删除（`scaffold-cleanup.json`）。
   - **原生界面交付（2026-10-17）**：原生 AMG 应用当前构建已启动（服务 `AMGUserInterface1792203282152`，PID 71389，默认 `.amg/data`，网关 `http://127.0.0.1:56483`）；经 AX 菜单 `amg.menu.item.open` 真实唤出，截图 `native-window-448065-presented.png` 及元数据确认真实渲染呈现。今日再次执行 `make check`（Go build/vet/test 所有包及 `amg-mac` 构建，27.07s）完整通过。
   - **当前实时传输状态（独立于历史通过记录）**：host 模型代理已由新持久主连接 `AMGTernHostMaster1792131945449` 恢复并实际 HTTP health 200 通过；Box LAN/TS 直连受限，via-host 建立 BoxMaster 后发生 `Timeout, server 100.68.219.107 not responding` exit 255，当前两条转发**未恢复**（证据 `current-interface-and-transport-status.json`）。旧 R5 残留的远端 sshd-session 68378 监听 60756 已由启动时间精确对齐后定向清理，未触碰系统 sshd。不可写全部当前实例依赖可用或当前三机复验通过。

## FAC-41 投递汇总与免打扰网关回执（2026-10-26）

本轮用真实网关二进制验证 FAC-41，不把包级测试当平台验收。运行 HEAD 为 `f004782fd4df6ffaf1b86bbfd684510c05383b6d`（本回执提交前）。该 HEAD 已合并最新 main 与 FAC-31 `56bbe0f`；复验修复了停用终结窗口、服务端窗口世代、全部订阅唤醒判定、严格时刻/时区、整值数字按字面量判定与指数边界溢出，并在同一源码上取得 core/api/cmd 测试（含 `-race`）通过以及下方真实网关回执。

- 命令：`make build && go run ./scripts/deliverysmoke --gateway-bin ./bin/amg --repo . --evidence-dir .amg/logs/delivery-smoke`
- 网关：每个阶段都是真实 `bin/amg serve --data-dir <临时目录> --listen 127.0.0.1:0 --config <临时配置>`；配置只安装一个可观测 Runtime 插件。插件进程是同一程序的 `--provider` 模式，按插件 stdio JSON-RPC 应答 `initialize` / `apps` / `runtimes` / `runtime.status` / `runtime.create_session` / `runtime.request_status` / `shutdown`，并把每个创建请求追加到 `runtime-creations.jsonl`。
- 事件与操作：全部事件经 `POST /api/v1/events` 真实入站；订阅、`amg_wait`、`amg_open`、通知/触发/订阅列表、取消与结束都走公开 HTTP 工具与管理路由，不直接改数据库。
- 结果：**20 pass / 0 fail**，退出码 0，66.58 秒（输出与上一轮逐字一致，本轮只更新 HEAD 与耗时）。证据目录 `.amg/logs/delivery-smoke/`（`final-output-f004782.log`、`gateway-phase{1,2,3}.log`、`runtime-creations.jsonl`、`delivery-smoke.json`，均为 gitignored 本机证据）。

完整输出：

```text
{"detail":"no notification and no wake at admission","event":"pass","name":"delivery.window_no_wake_at_admission"}
{"detail":"one wake with all 3 event ids; missing []","event":"pass","name":"delivery.window_single_wake_all_ids"}
{"detail":"aggregate title \"[GitHub] Push to  in 等 3 条事件\" names the window count","event":"pass","name":"delivery.window_aggregate_title"}
{"detail":"exactly one stored aggregate notification","event":"pass","name":"delivery.window_single_stored_notification"}
{"detail":"delivery summary state=dispatched count=3 reason=\"\"","event":"pass","name":"delivery.window_summary_visible"}
{"detail":"each collected event opens on its own and opening one leaves its siblings unseen","event":"pass","name":"delivery.window_each_event_openable"}
{"detail":"no Runtime create before the window came due","event":"pass","name":"delivery.new_session_no_create_before_due"}
{"detail":"one create with every event id (missing []) and the frozen instruction","event":"pass","name":"delivery.new_session_one_create_all_ids"}
{"detail":"delivery summary state=dispatched count=2","event":"pass","name":"delivery.new_session_window_summary"}
{"detail":"one trigger identifies the window and its last event","event":"pass","name":"delivery.new_session_one_trigger"}
{"detail":"second window blocked with \"launch budget exhausted: 1 new-session launches per 1h0m0s already dispatched in this window; no session was started for this event, and a window reset admits new events only, so this event is never launched later\" and the Runtime still saw 1 create(s)","event":"pass","name":"delivery.new_session_budget_charged_once"}
{"detail":"blocked state=blocked reason=\"免打扰时段内到期：不唤醒、不启动新会话，也不在时段结束后自动补发（事件保留为红点）\" count=2","event":"pass","name":"delivery.dnd_blocked_visible_reason"}
{"detail":"amg_wait stayed silent through the quiet window","event":"pass","name":"delivery.dnd_does_not_wake"}
{"detail":"several sweeps after the window ended delivered nothing","event":"pass","name":"delivery.dnd_no_backfill_after_window"}
{"detail":"blocked reason visible=true trigger failed=true creates before=1 after=1","event":"pass","name":"delivery.dnd_new_session_no_create_visible_trigger"}
{"detail":"a cancelled window dispatched 0 notification(s)","event":"pass","name":"delivery.cancel_mid_window_no_dispatch"}
{"detail":"an ended session's window dispatched 0 notification(s)","event":"pass","name":"delivery.session_end_mid_window_no_dispatch"}
{"detail":"restart delivered once with every id (missing \"\"), count=2","event":"pass","name":"delivery.restart_due_recovered_once"}
{"detail":"a second restart left 1 notification(s)","event":"pass","name":"delivery.restart_no_second_delivery"}
{"detail":"one Runtime create for the whole run","event":"pass","name":"delivery.runtime_creations_exactly_one"}

fac-41 delivery proof: 20 pass / 0 fail
```

覆盖说明：

- 汇总：窗口内 3 个事件，等待方恰好收到一条通知且正文包含全部 event id；通知列表只有一条；`delivery.state=dispatched`、`event_count=3`；逐个 `amg_open` 后各自 `seen=true`，打开一条不标记其余。
- new-session：到期前 0 次 Runtime create；到期后恰好 1 次，instruction 含两个 event id 与冻结 instruction；`launch-budget limit=1` 的下一窗口以 `launch budget exhausted` 落 blocked，Runtime 仍只有 1 次 create。
- 免打扰：窗口到期落 blocked，原因含「免打扰」，`amg_wait` 1.5 秒不返回；其后多个 sweep 仍无通知；同策略 new-session 窗口记 failed 触发、同一原因且 0 次 create。
- 重启：窗口在网关停止期间到期，第二次启动只投递一次并包含全部原 event id；第三次启动不再投递。
- 取消/结束：窗口到期前取消订阅或结束会话，之后均无通知。

本回执只覆盖 FAC-41 的上述真实网关场景；受影响包的单元测试与 `-race` 检查是补充，不写作平台验收。其他历史章节的通过数属于各自轮次。
## 本轮聚焦验证：Inbox 默认地址与自动回复地址（2026-10-26）

本轮新增 Inbox 默认地址：每个已登记会话拥有 `session.<id>`，每个稳定 owner 身份拥有 `agent.<owner>`；两者都不需要 token（只要求调用方已登记），`amg_send` 向默认地址发送时由 Core 自动填写 `reply_to = session.<sender>`，已读与通知按会话独立记录，离开的接收方历史可由同一 owner 的后续会话按授权补取（`scope=retained`）。

本轮完成的是隔离实例上的聚焦验证：独立网关 `127.0.0.1:18793`，仅经 CLI/HTTP 驱动（不涉及 Runtime 与模型）。证据目录为 `.amg/logs/fac-22-verify/`（gitignored，下表文件名均相对该目录）：

| 验证 | 观测结果 | 证据 |
| --- | --- | --- |
| 自动回复地址 | `sess_a` 发往 `session.sess_b` 的准入回执为 `channel=session.sess_b`、`reply_to=session.sess_a` | `send_a_to_b.json` |
| 接收方列表与打开 | 接收方 `amg_app` 列出该事件；`amg_open` 返回 `reply_to=session.sess_a`，64 位整数 `9007199254740993` 逐字保留 | `sess_b_inbox.json`、`sess_b_open.json` |
| 回复到达 | `sess_b` 回复 `session.sess_a`，回执 `channel=session.sess_a`、`reply_to=session.sess_b`，发送方收到 | `reply_b_to_a.json` |
| owner 广播 | `agent.agent_a` 广播投递到该 owner 的会话 | `replacement_retained.json` |
| 无驻留会话的 owner | 发往 `agent.agent_absent` 被准入且不创建触发；该 owner 之后的会话以 `scope=retained` 读到该消息，`received` 保持为空 | `send_dormant_owner.json`、`retained_dormant.json` |
| 结束与会话替换 | 结束 `sess_a` 后其默认规则消失；同 owner 的 `sess_a2` 以 retained 读回前会话地址上的消息；无关 owner 读到 `{"events":[]}` | `replacement_retained.json`、`summary.json` |
| 凭据边界 | 命名 Inbox 无 token 订阅 401、错误 token 403、正确 token 通过；默认地址无 token `amg_open` 401、错误 token 403 | `named_inbox.json`、`summary.json` |
| 生命周期限制 | 默认地址上 `mode=new-session` 被拒（400）；已取消的规则在重连后仍为取消，该地址不再投递 | `summary.json` |

本节记录的是聚焦验证与新场景，不构成完整套件通过。`scripts/smoke.go` 新增场景组 `inbox.default_addresses`（默认包含在完整 `make smoke` 内，可用 `--scenario inbox` 或 `--scenario inbox.default_addresses` 单独执行），含检查 `inbox.default_addresses_and_reply` 与 `inbox.default_address_rejects_new_session`，断言范围即上文「覆盖的命名检查」中的描述。

新增场景组已单独真实执行：`go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --scenario inbox.default_addresses --evidence-dir .amg/logs/fac-22-smoke --end-runtime-sessions` 报告 **3 pass / 0 fail / 0 skip**，`inbox.default_addresses_and_reply` 与 `inbox.default_address_rejects_new_session` 均为 pass，证据在该目录的 `smoke-results.json`。本轮未运行完整 `make smoke`；完整套件仍须由集成方在合并后执行一次，以其 `passed`/`failed` 计数为准，本文不预填该结果。

### 审查修复与行为回归（2026-10-26）

审查在 `f9170df` 上确认三项问题，均已修复并补行为回归（`internal/core/inbox_default_address_test.go`、`internal/plugin/inbox_default_address_test.go`）：

1. **同 owner 历史不再被 sibling 上限截断**：读作用域改为携带 owner 关系（`SameOwnerSessions{Owner, Caller}`），Core 用通用事实查询在会话表上判定 `received`/`retained`/未看/清除谓词与单通道读取，不再物化“最近 128 条 sibling”列表，保留游标绑定该关系。已知旧事件 ID 与保存期内的同 owner 历史都可读，其他 owner 仍拒绝。回归 `TestSameOwnerHistoryBeyondSiblingLimit`：同一 owner 又登记 130 个更新会话后，replacement 仍以 `retained` 读回并 `amg_open` 打开旧事件，无关 owner 得到 `unauthorized` 与空列表。
2. **默认规则初始化可续**：会话行先提交（授权器以它作登记事实），规则随后逐条经 Inbox 授权写入，完成点持久记录在 `subscribers.inbox_defaults_done`；第二条规则写失败会返回错误，下次登记（首次重试或重连）补齐缺失规则，而完成的初始化不再重跑，已取消的规则重连不复活。回归 `TestDefaultRuleInitializationResumesAfterFailure`（SQLite 触发器注入第二条规则写失败后重试补齐，再取消并重连验证不复活）。该标记不构成地址或历史权限，也不绕过 Inbox 授权器。
3. **session 地址目标校验 kind**：`session.<id>` 必须指向 `kind=session` 行；Agent 行被拒绝（400，`not a session`），不再产生无人可消费的成功投递，ended Session 地址仍接收投递。回归 `TestSessionAddressTargetRequiresSessionKind`。

文档同步：`docs/interfaces.md`（注册即收的初始化事务与完成点、发送目标 kind、同 owner 读取策略）与 `docs/data-model.md`（owner 关系读取、初始化标记）。

聚焦真实执行（提交 `7e5b887` 后从干净工作树构建，二进制 `vcs.revision=7e5b887cbfc4`、`vcs.modified=false`）：`go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --scenario inbox.default_addresses --evidence-dir .amg/logs/fac-22-smoke --end-runtime-sessions` 报告 **3 pass / 0 fail / 0 skip**（`smoke-results.json` 中 `ok=true`）。`go test ./...` 各包通过；`examples/plugins/herdr_runtime` 的 `TestLocalStatusAnswersAfterStalledRemoteProbe` 在整包并行负载下超时一次，单独重跑通过，本轮未改动该包。

### 复验 P1 修复：通知列表不嵌套取连接（2026-10-26）

复验在 `d83be8a` 上确认一处 P1：`Notifications` 在结果集未关闭时逐行调用 owner 关系授权（`ownerSessionChannelLocked`），而 Core 数据库只有一条连接，于是请求等待自己已占用的连接，同时持有 Core 互斥锁——同 owner 的通知读挂起、无关注册也被连带阻塞（复验 overlay `TestReviewSameOwnerNotificationRead` 251ms 超时 FAIL）。

修复：读作用域在查询前解析为 SQL 谓词（`eventScopePredicateLocked`，与 `Clear` 同一“先解析谓词、再执行”的模式，并按需限定 events 别名），通知列表一次查询内完成过滤，不再有任何逐行授权。语义不放松：跨 owner 仍读不到通知，取消自己地址规则后旧事件仍 `401`、`retained` 排除该地址、清红点不改变其状态。

回归 `TestSameOwnerNotificationReadCoversOwnerRelation`：同 owner 读到前任的那一条通知；跨 owner 为空；取消自己地址后 Detail `401`、`retained` 排除、`Clear` 后 `seen` 仍为 0；并发通知读与无关注册在超时内各自成功。复验者 overlay 同一用例在同源码上由超时 FAIL 变为 PASS；`go test -race ./internal/core ./internal/api` 通过。

真实 HTTP 复现（提交 `5b29d58` 后干净构建，二进制 `vcs.revision=5b29d587149a`、`vcs.modified=false`，独立网关 `127.0.0.1:18931` + 临时数据目录）：同一 owner 的 A/B，A 默认地址通知开启并向 `session.A` 投递后，带 B 的 `X-AMG-Session-ID` 读 `GET /api/v1/subscribers/A/notifications` 返回该一条（1ms 级），并发无关 `POST /api/v1/sessions` 亦在同一时刻成功，两者合计 0.059s——旧实现下二者互相阻塞。跨 owner 读通知为空、`amg_open` 401；取消 A 自己地址的全部规则后 `amg_open` 401、`retained` 排除该事件、通知列表清空。证据 `/tmp/amg-fac22-p1-http/http-receipts.json`（10/10 检查通过）。网关进程为本次一次性拉起，已停止。

## 本轮 FAC-23 切面聚焦真实执行（2026-10-26）

在提交 `ee45065` 的独立工作树干净构建（`go version -m bin/amg` 报 `vcs.revision=ee45065672e8a6b0d50fe8d6bf8c59795864226f`、`vcs.modified=false`）后，按切面聚焦执行，不重跑需要 Runtime/OMP 的既有基线。证据目录 `.amg/logs/fac-23-p2/`（gitignored，下表目录均相对该目录）：

| 运行 | 命令要点 | 结果 | 证据 |
| --- | --- | --- | --- |
| FAC-23 相关组 | `--scenario message,inbox,webhook.ingest,catalog.schema,historical.archive` | **49 pass / 0 fail / 0 skip** | `focused/smoke-results.json`、`focused/gateway.log` |
| 相邻回归组 | `--scenario message,webhook.ingest,session,notification,clear,dedup,detail,filter,stream,mcp,plugin.external` | **39 pass / 0 fail / 0 skip**（`ok=true`） | `extended/smoke-results.json`、`extended/gateway.log` |
| 归档可发现性（单组） | `--scenario historical.archive` | **5 pass / 0 fail / 0 skip**：`historical.archive_retained_reads`、`historical.archive_original_envelope`、`historical.archive_cli_retained`、`historical.archive_badge_and_restart` 全 pass | `archive/smoke-results.json`、`archive/gateway.log` |
| 统一订阅 | `--scenario subscription.unified` | **4 pass / 4 fail**：`subscription.defaults_in_session_silent`、`subscription.invalid_setup_rejected`、`subscription.ended_caller_cannot_manage` pass；其余 4 项仅因本环境未注册 Runtime（new-session 启动前置缺失）而 unconfirmed，记为 fail 并带原因 | `unified/smoke-results.json`、`unified/gateway.log` |

`go build ./...`、`go vet ./...` 通过；`go test -count=1 ./internal/core ./internal/api ./internal/plugin` 全绿。迁移矩阵（均 PASS）：`TestRetiredEventArchiveKeepsFactsReadable`（真实 Service+JetStream：原 ID、channel/`data.original`/载荷、未看徽标、通知改归属、`event_states`/triggers 不变、二次启动不重复）、`TestHistoricalMigrationResumesAfterCrash`（去重窗口内崩溃续跑复用已发布消息）、`TestHistoricalMigrationReclaimsAfterDedupWindow`（**超出去重窗口**后重启仍认领原序列：注入 1s 去重窗口、发布后等待 1.2s，断言流消息仍 4 条且复用序列；红检为 5 条）、`TestRetiredDirectRuleMovesToInboxDefaultAddress`（direct 规则改写；**停用规则迁移后行与最新 revision 均为 `enabled=0` 且不再投递**，启用规则仍投递、二次启动不追加 revision；红检显示停用规则被复活）、`TestLegacySubscriptionStorageMigration`、`TestMigrateSubscriptionMessagePaths`。

上一版回执中唯一的继承失败项 `inbox.history_cursor_pages_with_key` 已由 FAC-22 归属方在 `94c152f` 按契约拆分修正并合并进本分支，本轮新 head 复跑为 0 fail；细节见下节。本轮不声称完整 `make smoke` 通过，也不声称平台已验收。
### 继承断言修正：`inbox.history_cursor_pages_with_key`（2026-10-26）

该检查自 FAC-22 功能提交 `3ca3987` 起就失败（在 `f9170df` 与合并后 HEAD 上实测一致，非本轮修复引入）：它要求“无 token 的 retained 读取必须 401”，而 FAC-22 的默认地址契约规定已登记会话无需 token 即可读自己规则覆盖的地址与其 owner 关系范围。现按契约拆成两条断言：直接路由在**没有任何调用方凭证**时仍必须 401；已登记会话的无 token 读取返回 200，但**不得**读到具名 Inbox 的事件（该资源仍只认自己的 token）。更新后 `inbox.protected_app` 场景 **14 pass / 0 fail / 0 skip**（证据 `/tmp/amg-merged-fixed/smoke-results.json`，`no_key_status=401`、`reader_no_key_status=200`、`reader_no_key_leak=[]`），聚焦 `inbox.default_addresses` 仍 **3 pass / 0 fail / 0 skip**；`go test ./internal/core ./internal/api ./internal/plugin` 通过。
### 本轮聚焦验证：渠道提问 amg_ask（2026-10-26，合入 FAC-31 `56bbe0f` 与 fac-21 `9463237` 后复跑）

场景组 `channel.ask` 用真实网关与真实子进程渠道 App 驱动完整提问链路。渠道是仓库内的 owned 渠道进程 `internal/plugin/testdata/askchannel`（基于 `pkg/plugin` SDK：App 声明 ask 能力并由 Handlers.Ask 交付问题，SDK 负责 stdio JSON-RPC 与结果不明语义；平台传输换成受控目录，每个问题记录 `asked_<n>.json`，答案由测试写入 `go_<n>` 后经该 App 的后台 scope 发布），因此每一步都能从网关外部观察，没有任何 mock 注入进程内部。

命令与结果（`make build` 后执行；证据 `.amg/logs/fac-42-smoke/smoke-results.json`，`ok=true`）：

```sh
go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo . --scenario ask \
  --evidence-dir .amg/logs/fac-42-smoke
# [smoke] 6 passed, 0 failed, 0 skipped
```

| 检查 | 结论 |
| --- | --- |
| `serve.startup` | `amg serve` 在 127.0.0.1 动态端口以临时 data dir 启动并通过 /health |
| `ask.answer_chain_wait_open` | `amg_ask` 经子进程渠道收到问题并返回平台 `pm_1`；渠道自己的答案事件 `evt_…` 先到 `amg_wait`（通知的 App 是渠道 App）再由 `amg_open` 读到同一 `correlation_id`，随后只读状态为 `answered` 且 `answer_event_id` 等于该事件 |
| `ask.operation_replay_and_conflict` | 同一 `Idempotency-Key` 重放返回原问题、渠道收到的问题数不变（2→2）；同键换问题体返回 400 `ask operation conflict`；同会话第二个未决问题返回 400 `a question is already pending` |
| `ask.refusal_cleans_up` | 渠道确定性拒绝（`Dispatched=false`）以 400 带出渠道自己的文本，且本次提问创建的问题/订阅/调度都被清理：紧接着的提问正常发出并记 `sent` |
| `ask.expired_readable_fact` | 带 `deadline` 的问题发送后先记 `sent`（含平台 `message_id`），到期后只读状态成为 `expired` 并带 `resolved_at`；该事实由读取对账 `deadline_at` 持久确认，调度触发只是同一条终态的另一条路径 |
| `ask.unknown_outcome_never_resent` | 渠道进程在收到问题后直接退出：问题记 `unknown`、无 `message_id`，渠道侧只收到一次（5→6）；同操作重放返回同一行且不再发送（6→6） |

**到期可读事实的来源**：`ask_requests.deadline_at` 是唯一权威，`amg_ask` 只读状态在每次读取时用 `settleAskReadLocked` 对账（到期即写 `expired` + `resolved_at` 并清理订阅与调度）；Core 的到期调度是同一终态的另一条投递路径，重启或丢失 claim 都不会让问题失去终态。

**强制订阅的精确过滤**：“答案归并”只认同一条事实链：事件必须属于声明该提问能力的同一 App（`event.AppID` 的 `ask.answer_type`）、类型等于该 App 声明的答案类型、`correlation_id` 等于本问题 Core 铸造的相关 id；三者任一不匹配都只保存事件、不移动状态。回归里另有一条“外来 correlation_id 的答案不归并”用例（`internal/plugin/ask_acceptance_test.go`）。

**协议超时路径**：`TestAskProtocolTimeoutUnknownNeverResent` 用 `hang` 目标让渠道读到问题后永不回应，`amg_ask` 被 Core 自己的 15s 发送超时收束为 `unknown`（`Dispatched=true`、无 `message_id`），渠道只收到一次，同操作重放返回原状态且不重发；`die` 分支覆盖写入后进程失联，两者都落在“绝不重发”。

**到期回调**：`internal/core/ask_deadline_callback_test.go` 不调用 `AskState`（读取会按 `deadline_at` 对账），直接读原始行等待调度回调把问题推进为 `expired` 并删除强制订阅，证明 ask 的到期登记与截止 handler 都在内部 `coreScope` 下真实生效（FAC-31 起 App scope 不得声明内部 owner，遗漏会在 `New`/登记处以 `ErrForbidden` 暴露）。同一提交树上 `go vet ./...` 干净、`go test ./...` 全部包通过（含此前 fac-21 基线红灯 `TestRestoreRejectsHandshakeOnlyRuntimeClaim`，由 `2d3515c` 修复后转绿）。
