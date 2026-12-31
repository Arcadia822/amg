package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Tools struct {
	Core    *core.Service
	Catalog model.Catalog
}

// ToolSpec is one agent tool definition: the argument properties, the required
// arguments, and the catalog-derived schema fragments that make an app-specific
// filter enum visible to a model. Branches are alternative input schemas that
// discriminate the same tool per app; Conditions are fragments combined into one
// input schema.
type ToolSpec struct {
	Name        string
	Description string
	Properties  map[string]any
	Required    []string
	Branches    []map[string]any
	Conditions  []map[string]any
}

// schemaDefsKey carries the shared filter definitions built from the live catalog
// into Schema(), which hoists them to the document root. It is never a real tool
// argument: Schema() removes it from properties before publishing.
const schemaDefsKey = "$defs"

// ToolSpecs is the single tool-definition source. Filter enums come from the live
// catalog, so a host never maintains a second copy of the subscribe properties.
func ToolSpecs(catalog model.Catalog) []ToolSpec {
	defs := map[string]any{}
	branches := subscribeBranches(catalog, defs)
	str := func(description string) any { return map[string]any{"type": "string", "description": description} }
	integer := func(description string) any { return map[string]any{"type": "integer", "description": description} }
	filters := func() any { return map[string]any{"type": "array", "items": genericFilter()} }
	stringsArray := func(description string) any {
		return map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": description}
	}
	newSessionSetup := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"runtime":     str("新会话 Runtime 执行目标标识；已绑定会话可省略，独立调用方必须指定已注册 Runtime"),
			"harness":     str("新会话 Harness 标识；已绑定会话可省略"),
			"workspace":   str("新会话工作区路径；已绑定会话可省略"),
			"instruction": map[string]any{"type": "string", "minLength": 1, "description": "新会话初始指令，必填非空"},
		},
		"required":             []string{"instruction"},
		"additionalProperties": false,
	}

	groupMemberSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"handle":     str("群内唯一 @提及句柄（小写字母/数字/连字符/下划线，all 为保留字；省略时由 owner_id 或 session_id 派生）"),
			"owner_id":   str("长期身份 owner_id（与 session_id 二选一）"),
			"session_id": str("具体会话 session_id（与 owner_id 二选一，允许多会话独立入群）"),
		},
		"additionalProperties": false,
	}

	specs := []ToolSpec{
		{"amg_apps", "列出当前会话应用与未看数，不改变状态。", map[string]any{}, nil, nil, nil},
		{"amg_runtimes", "列出已声明的 Runtime 规格及其在线状态。", map[string]any{}, nil, nil, nil},
		{"amg_session_facts", "只读读取当前会话自身的事实：状态、稳定 owner、endpoint 在线与租约到期时间、注册时间、活跃会话订阅数。只能读调用方自己的会话；不绑定、不订阅、不改变任何状态。", map[string]any{}, nil, nil, nil},
		{"amg_channels", "只读读取 bot_channel 能力：分别给出提供方声明（supported）、显式 owner 绑定（bound）与已记录的双向收发验证（verified）；不绑定资源、不创建订阅、不选择 runtime。未绑定资源可通过 amg_resource_bind 绑定到当前会话 owner。", map[string]any{}, nil, nil, nil},
		{"amg_app", "分页读取应用事件概要，不标已看。", map[string]any{
			"app_id":      str("应用标识"),
			"cursor":      str("上一页 next_cursor"),
			"limit":       integer("每页条数，1至100"),
			"scope":       map[string]any{"type": "string", "enum": []string{"received", "retained"}, "description": "读取作用域：received（默认，当前会话已交付事件）或 retained（按授权补取保留事件）"},
			"resource_id": str("Exact concrete App resource identifier"),
		}, []string{"app_id"}, nil, nil},
		{"amg_open", "按需读取事件原始详情并标为当前会话已看。fields 为点分字段路径，offset/limit 对 JSON 文本按 Unicode 字符分页。", map[string]any{"event_id": str("事件标识"), "fields": map[string]any{"type": "array", "items": map[string]any{"type": "string"}}, "offset": integer("从0开始的字符偏移"), "limit": integer("最多返回字符，1至20000")}, []string{"event_id"}, nil, nil},
		{"amg_notifications", "读取通知概要，不改变红点或已看状态。", map[string]any{}, nil, nil, nil},
		{"amg_clear", "分别清除通知或红点，不删除事件，不标已看。", map[string]any{"target": map[string]any{"type": "string", "enum": []string{"notifications", "badges"}}, "app_id": str("可选应用范围"), "event_id": str("可选单条事件范围")}, []string{"target"}, nil, nil},
		{"amg_wait", "有界等待下一条新通知，不标已看。", map[string]any{"timeout_ms": integer("等待毫秒，1至300000，默认30000")}, nil, nil, nil},
		{"amg_subscribe", "创建当前会话订阅。mode 省略时取 App 声明的默认模式（未声明则 in-session，随创建会话结束失效），new-session 在匹配时按创建时快照启动新会话，可选模式受 App 交付声明约束；filters 支持严格 eq/in/exists/gte/lte/prefix 且全条件 AND，每个字段可用的操作符见 schema；enable-notify 省略或为 null 时取 App 声明的默认通知，显式 false 保持关闭；once 在首个匹配事件落地后终止，deadline 到期即终止，两者都只停止未来动作；delivery-policy 只影响唤醒，不改变事件原文与已读状态。", map[string]any{
			"id":                str("可选可读订阅 slug 标识（^[a-z0-9][a-z0-9_-]{0,63}$），省略时自动生成；与已存在或终态记录冲突时返回 409 conflict"),
			"app":               str("应用稳定标识"),
			"resource_id":       str("Exact concrete App resource identifier"),
			"mode":              map[string]any{"type": "string", "enum": []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}, "description": "订阅模式，省略时取 App 声明的默认模式；实际可选值按 App 交付声明收窄"},
			"filters":           filters(),
			"enable-notify":     map[string]any{"type": []string{"boolean", "null"}, "description": "是否通知，省略或 null 时取 App 声明的默认通知，显式 false 保持关闭"},
			"once":              map[string]any{"type": "boolean", "description": "单次订阅：首个匹配事件落地即终止，默认 false；终止的订阅不会因再次修改而复活，续订须新订阅"},
			"deadline":          map[string]any{"type": "string", "format": "date-time", "description": "RFC3339 截止时间，必须在未来；到期即终止，事件只在到达早于截止时匹配；无截止请省略字段（空串与 null 一律拒绝）"},
			"new-session-setup": newSessionSetup,
			"launch-budget": map[string]any{
				"type":        "object",
				"description": "new-session 启动预算，缺省每 1h 固定翻滚窗口最多 10 次启动；随订阅修订冻结，只影响之后收到的事件",
				"properties": map[string]any{
					"limit":  map[string]any{"type": "integer", "minimum": 1, "description": "固定翻滚窗口内最多启动的新会话次数，至少 1"},
					"window": map[string]any{"type": "string", "description": "固定翻滚窗口时长（Go duration，如 30m、1h），必须为正"},
				},
				"additionalProperties": false,
			},
			"delivery-policy": map[string]any{
				"type":        "object",
				"description": "投递保护，缺省关闭（完全保持现有行为）；随订阅修订冻结，只影响之后收到的事件",
				"properties": map[string]any{
					"window-seconds": map[string]any{"type": "integer", "minimum": 0, "maximum": 86400, "description": "汇总窗口秒数：窗口内的多次命中合并为一次唤醒并携带全部事件 ID；0 表示不汇总"},
					"dnd": map[string]any{
						"type":        "object",
						"description": "每日免打扰时段：时段内不唤醒、不启动新会话，也不在时段结束后自动补发；按窗口到期时刻判定，并按 tz 的墙钟计算",
						"properties": map[string]any{
							"start": str("时段开始，HH:MM，时区内墙钟，含边界"),
							"end":   str("时段结束，HH:MM，时区内墙钟，不含边界；不晚于 start 表示跨午夜"),
							"tz":    str("IANA 时区，例如 Asia/Shanghai"),
						},
						"required":             []string{"start", "end", "tz"},
						"additionalProperties": false,
					},
				},
				"additionalProperties": false,
			},
			"channel":   str("作用域地址：App 声明的 canonical channel（具名 Inbox 只接受 inbox.<id>；session.<id>/agent.<owner> 默认地址已停用）；仅 in-session"),
			"behaviors": stringsArray("订阅命中时执行的行为标识；仅 in-session"),
		}, []string{"app"}, branches, subscribeConditions(catalog)},
		{"amg_subscriptions", "列出调用方可管理的统一订阅：本会话的 in-session 订阅，以及同一稳定身份的 new-session 订阅；status 为 active/consumed/expired/cancelled，expired_at 是失效的截止时间。", map[string]any{}, nil, nil, nil},
		{"amg_unsubscribe", "取消指定订阅的未来动作，不终止已启动会话；只接受调用方拥有的订阅。", map[string]any{"subscription_id": str("订阅标识")}, []string{"subscription_id"}, nil, nil},
		{"amg_send", "发送或更新消息，target 只接受具名 inbox.<id>、Inbox 资源 ID 或注册 App 资源 ID；session.<id>/agent.<owner> 默认地址已停用。具名 Inbox 投递为单向，reply_to 为空，只需传 content。针对飞书渠道资源（feishu_<resource_id>），支持主动外发（mode: send）、回复入站事件（mode: reply / reply_to_event_id）及原地更新交互卡片（mode: update / message_id）；卡片模式（默认或 render_mode: card）必须提供结构化 card_spec（推荐，自动编译为 Schema 2.0 卡片）或完整 Schema 2.0 card 对象，不支持纯 Markdown content 兜底渲染为卡片；render_mode: text 仅用于 send/reply 下的简短单行纯文本确认。任务消息使用 agent://@amg/<task_id> 与 amg_task_message。", map[string]any{
			"format":            map[string]any{"type": "string", "enum": []string{"amg.message.v1"}, "description": "消息协议格式，固定为 amg.message.v1"},
			"target":            str("目标地址：inbox.<id> 或裸 Inbox 资源 ID（具名 Inbox），或注册 App 资源 ID（如 feishu_<resource_id>）。session.<id>、agent.<owner> 默认地址与裸 session ID 已停用"),
			"title":             map[string]any{"type": []string{"string", "null"}, "description": "可选消息标题（用于 Inbox 或 render_mode: text）；飞书卡片模式请在 card_spec.title 中设置"},
			"content":           str("消息正文（Inbox 及 render_mode: text 时必填；提供 card_spec 或 card 时可省略）"),
			"data":              map[string]any{"type": "object", "description": "可选结构化业务KV数据，按JSON原样保存（大整数不转浮点），mentions等键无特殊语义；省略时规范化为空对象", "additionalProperties": true},
			"mode":              map[string]any{"type": "string", "enum": []string{"send", "reply", "update"}, "description": "可选发送模式：send（默认，主动外发）、reply（回复入站事件，需提供 reply_to_event_id）或 update（原地更新已发送交互卡片，需提供 message_id 与 card_spec 或 card）"},
			"message_id":        map[string]any{"type": "string", "minLength": 1, "description": "可选目标平台消息 ID（如飞书 om_...）；mode 为 update 时必填，指定后默认进入 update 模式并调用平台 PATCH 原地更新交互卡片"},
			"reply_to_event_id": str("可选被回复的入站事件 ID（来自 amg_app/amg_open）；指定后默认进入 reply 模式，复用独占认领、幂等键与 amg_channels 双向 verified 记录"),
			"reply_in_thread":   map[string]any{"type": "boolean", "description": "可选是否回复到该入站消息的话题线程内（仅 reply 模式有效，默认 false）"},
			"render_mode":       map[string]any{"type": "string", "enum": []string{"card", "text"}, "description": "可选渠道渲染模式：card（默认，要求提供 card_spec 或 Schema 2.0 card）或 text（显式纯文本，仅用于 send/reply，不可与 card_spec/card 同用）"},
			"card_spec": map[string]any{
				"type":        []string{"object", "string", "null"},
				"description": "飞书唯一标准结构化卡片规范（自动编译为 Schema 2.0 交互卡片，1 行标题头无副标题/标签，与 card 及 render_mode: text 互斥）。进展汇报按 Epic 分组（epics[] 含配色/icon/百分比，无进度条）+ 零散任务 other_tasks（无百分比/进度条）+ 仅真实阻塞填 blockers（无阻塞则省略，禁止输出“阻塞 · 无”）；人工接管卡片须聚焦单条 handoff（每卡最多 1 条，禁止与 epics/other_tasks 混发；选项 label/button_label 必须为简明中文人话且不展示 opt.id；不输出稍后提醒/刷新按钮；已处理时仅在顶部展示 1 条 ☑️ 横幅）；tasks[] 单行展示且默认折叠（tasks_expanded 默认 false，禁止输出机器/运行环境名与内部 ID tsk*/evt_*/tmr_*/sub_*/om_*/tern-*）。",
				"properties": map[string]any{
					"title":    str("卡片 1 行标题（接管卡自动加 🙋 待你决策 · / 🛠 待你操作 · / ⛔ 异常待处理 · / ☑️ 已处理 · 前缀；普通卡默认 📋 进展汇报）"),
					"template": map[string]any{"type": "string", "enum": []string{"blue", "wathet", "turquoise", "green", "yellow", "orange", "red", "carmine", "violet", "purple", "indigo", "grey", "default"}, "description": "可选顶栏配色覆盖；省略时按 resolved(grey) → error(red) → decision/action/blockers/blocked(orange) → done(green) → blue 自动推导"},
					"status":   map[string]any{"type": "string", "enum": []string{"active", "done", "blocked", "error"}, "description": "卡片整体状态：active / done / blocked / error"},
					"revision": str("可选顶部灰色修订时间行（用于 mode: update）"),
					"resolved": str("可选已处理横幅文案（仅在顶部渲染 1 条 ☑️ 灰框、置灰顶栏与接管框、禁用回调按钮并保留链接可点）"),
					"summary":  str("可选 1 句话总结或导语"),
					"epics": map[string]any{
						"type":        "array",
						"description": "按 Epic 分组的进展段落（每项独立成段，带配色/icon/可选百分比，无进度条；不可与 handoff 混用）",
						"items": map[string]any{
							"type":     "object",
							"required": []string{"title", "summary"},
							"properties": map[string]any{
								"title":    str("Epic 名称"),
								"progress": map[string]any{"type": []string{"string", "number"}, "description": "可选进度（数字如 85 自动渲染为 85%，字符串如 \"85%\" 原样保留）"},
								"color":    str("可选字体配色（省略时自动轮换 purple/blue/indigo/turquoise/wathet/orange）"),
								"icon":     str("可选图标（省略时自动轮换 🔑/📊/🚀/🧩/⚙️/📌）"),
								"summary":  str("简明人话进展说明"),
							},
						},
					},
					"other_tasks": map[string]any{
						"type":        []string{"string", "object", "null"},
						"description": "与 epics 并列的零散/非 Epic 事项（无百分比、无进度条；为空时省略；不可与 handoff 混用）",
						"properties": map[string]any{
							"title":   str("标题（默认“其他任务”）"),
							"icon":    str("图标（默认 📌）"),
							"color":   str("字体配色（默认 grey）"),
							"summary": str("零散事项简明说明"),
						},
					},
					"body":     map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}, "description": "可选常规通知或补充段落（单字符串或字符串数组）"},
					"blockers": map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}, "description": "仅存在真实阻塞时填写（单字符串或字符串数组）；无阻塞时省略，禁止填写“无”"},
					"handoff": map[string]any{
						"type":        "object",
						"description": "推荐：单条人工决策/操作/异常接管块（每张卡片最多 1 条，不可与 epics/other_tasks 混用）",
						"required":    []string{"type", "title"},
						"properties": map[string]any{
							"type":       map[string]any{"type": "string", "enum": []string{"decision", "action", "error"}},
							"issue":      str("业务议题编号（如 FAC-123）"),
							"id":         str("可选标识（优先填 issue）"),
							"title":      str("接管项标题"),
							"task":       str("可选关联任务标识"),
							"key":        str("可选决策键"),
							"waiting":    str("可选已等待时长"),
							"snoozed":    str("可选推迟提醒时间"),
							"resolved":   str("可选该项已处理说明（与顶层 resolved 合并为顶部唯一 ☑️ 横幅）"),
							"if_ignored": str("可选不处理的影响说明"),
							"detail":     map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}, "description": "可选补充明细（支持单字符串或字符串数组）"},
							"link":       map[string]any{"type": "object", "properties": map[string]any{"label": str("链接文案"), "url": str("默认跳转 URL"), "app_url": str("可选端内 URL")}},
							"question":   str("decision 类型必填：待决策问题"),
							"options": map[string]any{
								"type": "array",
								"items": map[string]any{
									"type":     "object",
									"required": []string{"id", "label", "effect"},
									"properties": map[string]any{
										"id":           str("回调标识（仅写入回调 payload，绝不在界面或按钮中展示）"),
										"label":        str("面向用户的简明中文选项文案（禁止英文 slug/命令）"),
										"button_label": str("可选更短的中文按钮文案（省略时使用 label）"),
										"effect":       str("选项影响说明"),
										"recommended":  map[string]any{"type": "boolean"},
									},
								},
							},
							"request":  str("action 类型必填：需要人工完成的操作"),
							"steps":    map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}},
							"reason":   str("error 类型必填：故障原因"),
							"relaunch": map[string]any{"type": "boolean"},
						},
					},
					"handoffs": map[string]any{
						"type":        "array",
						"maxItems":    1,
						"description": "兼容字段（最多 1 条，推荐直接用单数 handoff；与 handoff 及 epics/other_tasks 互斥）",
						"items": map[string]any{
							"type":     "object",
							"required": []string{"type", "title"},
							"properties": map[string]any{
								"type":       map[string]any{"type": "string", "enum": []string{"decision", "action", "error"}},
								"issue":      str("业务议题编号（如 FAC-123）"),
								"id":         str("可选标识（优先填 issue）"),
								"title":      str("接管项标题"),
								"task":       str("可选关联任务标识"),
								"key":        str("可选决策键"),
								"waiting":    str("可选已等待时长"),
								"snoozed":    str("可选推迟提醒时间"),
								"resolved":   str("可选该项已处理说明"),
								"if_ignored": str("可选不处理的影响说明"),
								"detail":     map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}, "description": "可选补充明细（支持单字符串或字符串数组）"},
								"link":       map[string]any{"type": "object", "properties": map[string]any{"label": str("链接文案"), "url": str("默认跳转 URL"), "app_url": str("可选端内 URL")}},
								"question":   str("decision 类型必填：待决策问题"),
								"options": map[string]any{
									"type": "array",
									"items": map[string]any{
										"type":     "object",
										"required": []string{"id", "label", "effect"},
										"properties": map[string]any{
											"id":           str("回调标识（仅写入回调 payload，绝不展示）"),
											"label":        str("面向用户的简明中文选项文案（禁止英文 slug/命令）"),
											"button_label": str("可选更短的中文按钮文案"),
											"effect":       str("选项影响说明"),
											"recommended":  map[string]any{"type": "boolean"},
										},
									},
								},
								"request":  str("action 类型必填：需要人工完成的操作"),
								"steps":    map[string]any{"type": []string{"string", "array"}, "items": map[string]any{"type": "string"}},
								"reason":   str("error 类型必填：故障原因"),
								"relaunch": map[string]any{"type": "boolean"},
							},
						},
					},
					"tasks": map[string]any{
						"type":        "array",
						"description": "单行任务清单（默认折叠，按待接手→阻塞→进行中→排队→已暂停→待办→已完成排序；不渲染机器名/运行环境）",
						"items": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"issue":    str("议题编号或简称（如 FAC-531、BYOK）"),
								"id":       str("可选标识（优先填 issue）"),
								"title":    str("简短任务标题（自动压成单行）"),
								"state":    map[string]any{"type": "string", "enum": []string{"waiting", "blocked", "running", "queued", "paused", "backlog", "done"}},
								"progress": str("可选进度说明（如 \"85% · 独立 CR 中\"）"),
								"note":     str("可选简短补充说明"),
							},
						},
					},
					"tasks_expanded": map[string]any{"type": "boolean", "description": "是否默认展开任务列表（默认 false 折叠）"},
					"card_id":        str("可选回调卡片 ID"),
					"nonce":          str("可选回调防重放随机数"),
				},
			},
			"card":              map[string]any{"type": []string{"string", "object", "null"}, "description": "可选自定义飞书 Schema 2.0 交互卡片 JSON（字符串或 JSON 对象）；与 card_spec 和 render_mode: text 互斥"},
		}, []string{"format", "target"}, nil, []map[string]any{
			{
				"if": map[string]any{
					"required":   []string{"mode"},
					"properties": map[string]any{"mode": map[string]any{"const": "update"}},
				},
				"then": map[string]any{
					"required": []string{"message_id"},
					"anyOf": []map[string]any{
						{"required": []string{"card_spec"}, "properties": map[string]any{"card_spec": map[string]any{"type": []string{"object", "string"}}}},
						{"required": []string{"card"}, "properties": map[string]any{"card": map[string]any{"type": []string{"string", "object"}}}},
					},
				},
			},
			{
				"if": map[string]any{
					"required": []string{"message_id"},
					"not":      map[string]any{"required": []string{"mode"}},
				},
				"then": map[string]any{
					"anyOf": []map[string]any{
						{"required": []string{"card_spec"}, "properties": map[string]any{"card_spec": map[string]any{"type": []string{"object", "string"}}}},
						{"required": []string{"card"}, "properties": map[string]any{"card": map[string]any{"type": []string{"string", "object"}}}},
					},
				},
			},
			{
				"if": map[string]any{
					"not": map[string]any{"required": []string{"message_id"}},
				},
				"then": map[string]any{
					"anyOf": []map[string]any{
						{"required": []string{"content"}},
						{"required": []string{"card_spec"}, "properties": map[string]any{"card_spec": map[string]any{"type": []string{"object", "string"}}}},
						{"required": []string{"card"}, "properties": map[string]any{"card": map[string]any{"type": []string{"string", "object"}}}},
					},
				},
			},
			{
				"if": map[string]any{
					"required":   []string{"mode"},
					"properties": map[string]any{"mode": map[string]any{"enum": []string{"send", "reply"}}},
				},
				"then": map[string]any{
					"properties": map[string]any{"message_id": false},
					"anyOf": []map[string]any{
						{"required": []string{"content"}},
						{"required": []string{"card_spec"}, "properties": map[string]any{"card_spec": map[string]any{"type": []string{"object", "string"}}}},
						{"required": []string{"card"}, "properties": map[string]any{"card": map[string]any{"type": []string{"string", "object"}}}},
					},
				},
			},
		}},
		{"amg_catalog", "发现应用事件类型、严格过滤字段与参数化订阅模板。", map[string]any{"app_id": str("可选应用标识")}, nil, nil, nil},
		{"amg_validate", "按应用Schema校验过滤条件（eq/in/exists/gte/lte/prefix），或展开参数化模板；不创建订阅。conditions 与 template_id/parameters 二选一。", map[string]any{"app_id": str("应用标识"), "conditions": map[string]any{"type": "array", "items": map[string]any{"type": "object"}}, "template_id": str("目录中的模板标识"), "parameters": map[string]any{"type": "object", "additionalProperties": true}}, []string{"app_id"}, nil, nil},
		{"amg_group_create", "创建通用持久讨论群（persistent）或临时讨论群（temporary），自由指定群成员与群内 @handle（不限制角色名称或 Agent 类型），可选 ttl_seconds / expires_at / close_policy 与 max_hops。", map[string]any{
			"id":           str("可选可读群 slug 标识（^[a-z0-9][a-z0-9_-]{0,63}$），省略时自动生成；重复时返回 409 conflict"),
			"key":          str("可选群自定义 key（同一时刻活跃群中唯一）"),
			"kind":         map[string]any{"type": "string", "enum": []string{model.GroupKindPersistent, model.GroupKindTemporary}, "description": "群类型：persistent（持久群，默认）或 temporary（临时群）"},
			"title":        str("可选群标题"),
			"members":      map[string]any{"type": "array", "items": groupMemberSchema, "description": "群成员列表；每个成员指定 owner_id 或 session_id（二选一），可选 handle"},
			"max_hops":     map[string]any{"type": "integer", "minimum": 0, "maximum": 100, "description": "最大自动交接跳数（默认 4；0 表示不限制）"},
			"ttl_seconds":  map[string]any{"type": "integer", "minimum": 1, "description": "临时群可选存活秒数（到期自动关闭）"},
			"expires_at":   map[string]any{"type": "string", "format": "date-time", "description": "临时群可选 RFC3339 到期时间（与 ttl_seconds 二选一）"},
			"close_policy": map[string]any{"type": "string", "enum": []string{model.GroupClosePolicyAllMembersEnded, model.GroupClosePolicyAnyMemberOffline, model.GroupClosePolicyManual}, "description": "临时群自动关闭策略：all_members_ended（默认）、any_member_offline 或 manual"},
			"metadata":     map[string]any{"type": "object", "additionalProperties": true, "description": "可选自定义元数据"},
		}, []string{"members"}, nil, nil},
		{"amg_group_list", "列出当前会话可见的讨论群（作为群成员或创建者）。", map[string]any{
			"kind":   map[string]any{"type": "string", "enum": []string{model.GroupKindPersistent, model.GroupKindTemporary}, "description": "可选按群类型筛选"},
			"status": map[string]any{"type": "string", "enum": []string{model.GroupStatusActive, model.GroupStatusClosed}, "description": "可选按状态筛选（active/closed）"},
		}, nil, nil, nil},
		{"amg_group_members", "在活跃讨论群中添加或移除成员（仅成员或创建者可调用）。", map[string]any{
			"group_id": str("群 ID 或群 key"),
			"add":      map[string]any{"type": "array", "items": groupMemberSchema, "description": "要加入的新成员列表"},
			"remove":   stringsArray("要移除的成员 handle 列表"),
		}, []string{"group_id"}, nil, nil},
		{"amg_group_post", "在活跃讨论群中发送消息，支持 Markdown 遮罩 @handle 与 @all 门铃提醒（不触发代码块/引用/URL/邮箱内 @），支持自定义 metadata 与 max_hops 截断。", map[string]any{
			"group_id":      str("群 ID 或群 key"),
			"sender_handle": str("可选发送者群内 handle（省略时自动匹配调用方在群内的成员身份；若指定则须与调用方匹配）"),
			"to":            stringsArray("可选明确指定的接收 handle 列表（支持 all）"),
			"body":          map[string]any{"type": "string", "minLength": 1, "description": "Markdown 消息正文"},
			"hop":           map[string]any{"type": "integer", "minimum": 0, "description": "当前交接跳数（默认 0）"},
			"metadata":      map[string]any{"type": "object", "additionalProperties": true, "description": "可选自定义消息元数据"},
		}, []string{"group_id", "body"}, nil, nil},
		{"amg_group_messages", "按顺序读取讨论群消息（群关闭后仍只读可读），并可按 target_handle 拆分为 addressed（提及/发给目标）与 context（其余上下文）。", map[string]any{
			"group_id":      str("群 ID 或群 key"),
			"target_handle": str("可选目标 handle（省略时若调用方为群成员则默认按自身 handle 拆分）"),
			"after_seq":     map[string]any{"type": "integer", "minimum": 0, "description": "可选起始 seq 游标"},
			"limit":         map[string]any{"type": "integer", "minimum": 1, "maximum": 200, "description": "最多返回条数，默认 50，上限 200"},
		}, []string{"group_id"}, nil, nil},
		{"amg_group_stop", "立即触发讨论群紧急 Stop 截断（Agent 工具仅允许 stopped=true 熔断；恢复需通过管理面 HTTP API）。", map[string]any{
			"group_id": str("群 ID 或群 key"),
			"stopped":  map[string]any{"type": "boolean", "description": "须为 true 以触发紧急截断"},
			"by":       str("可选附加原因标记（实际归因绑定调用会话身份）"),
		}, []string{"group_id"}, nil, nil},
		{"amg_group_close", "手动关闭活跃讨论群（保留全部消息历史只读可读，不结束成员会话）。", map[string]any{
			"group_id": str("群 ID 或群 key"),
			"reason":   str("可选关闭原因"),
		}, []string{"group_id"}, nil, nil},
		{"amg_dm_open", "打开或复用与目标 peer 的 1v1 伴随私聊 DM（pair_key 单例幂等）。可选指定可读 slug id 与标题。", map[string]any{
			"peer":     str("目标对端（如 luna、agent:luna、owner:luna 或 session:<id>）"),
			"id":       str("可选可读 DM slug 标识（^[a-z0-9][a-z0-9_-]{0,63}$），省略时自动生成"),
			"title":    str("可选 DM 标题"),
			"metadata": map[string]any{"type": "object", "additionalProperties": true, "description": "可选自定义元数据"},
		}, []string{"peer"}, nil, nil},
		{"amg_dm_list", "列出当前会话可见的 1v1 伴随私聊 DM（严格按双方隔离）。", map[string]any{
			"status": map[string]any{"type": "string", "enum": []string{string(model.DMStatusActive), string(model.DMStatusClosed)}, "description": "可选按状态筛选（active/closed）"},
			"peer":   str("可选按对端 peer 筛选（如 luna、agent:luna、session:<id>）"),
		}, nil, nil, nil},
		{"amg_dm_send", "在 1v1 伴随私聊 DM 中发送消息（免 @提及 与 max_hops）。传入 peer 时若不存在活跃 DM 将自动创建；幂等键取自 Idempotency-Key 或 _meta[\"amg/operation-id\"]。", map[string]any{
			"dm_id":    str("精确 DM ID（与 peer 二选一）"),
			"peer":     str("目标对端 peer（与 dm_id 二选一；无活跃 DM 时自动打开）"),
			"body":     map[string]any{"type": "string", "minLength": 1, "description": "消息正文（必填非空）"},
			"metadata": map[string]any{"type": "object", "additionalProperties": true, "description": "可选自定义消息元数据"},
		}, []string{"body"}, nil, nil},
		{"amg_dm_messages", "按顺序读取 1v1 伴随私聊 DM 消息（DM 关闭后仍只读可读）。", map[string]any{
			"dm_id":     str("精确 DM ID（与 peer 二选一）"),
			"peer":      str("目标对端 peer（与 dm_id 二选一）"),
			"after_seq": map[string]any{"type": "integer", "minimum": 0, "description": "可选起始 seq 游标"},
			"limit":     map[string]any{"type": "integer", "minimum": 1, "maximum": 200, "description": "最多返回条数，默认 50，上限 200"},
		}, nil, nil, nil},
		{"amg_dm_close", "关闭活跃 1v1 伴随私聊 DM（保留全部消息历史只读可读，并清理挂起的 Mail Hold）。", map[string]any{
			"dm_id":  str("精确 DM ID（与 peer 二选一）"),
			"peer":   str("目标对端 peer（与 dm_id 二选一）"),
			"reason": str("可选关闭原因"),
		}, nil, nil, nil},
		{"amg_agent_claim", "认领或顶替稳定 Agent 名称（如 factory-io-mono.luna）。名称不存在时自动登记。当前持有者为 agy 会话时可立即顶替。其他活跃会话须心跳失联超过 2 分钟才可顶替。默认将旧会话活跃的 in-session 订阅迁移到当前会话（去重）；显式传 migrate_subscriptions=false 时改为取消旧订阅。", map[string]any{
			"name":                  str("要认领或顶替的稳定名称（例如 factory-io-mono.luna）"),
			"migrate_subscriptions": map[string]any{"type": "boolean", "description": "顶替旧会话时是否迁移其活跃的 in-session 订阅到当前会话（默认 true；false 时取消旧订阅）"},
		}, []string{"name"}, nil, nil},
		{"amg_resource_bind", "将尚未绑定归属的具体应用资源（如未绑定的飞书机器人 feishu_*）绑定到当前会话的稳定 owner_id（已绑定给自己时幂等成功；若已属于其他 owner 则拒绝，不抢占）。如需使用具名身份，请先调用 amg_agent_claim。", map[string]any{
			"app_id":      str("应用标识（例如 lark）"),
			"resource_id": str("具体资源标识（例如 feishu_...，可从 amg_channels 或 amg_catalog 获取）"),
		}, []string{"app_id", "resource_id"}, nil, nil},
	}
	if len(defs) > 0 {
		for i := range specs {
			if specs[i].Name == "amg_subscribe" {
				props := make(map[string]any, len(specs[i].Properties)+1)
				for k, v := range specs[i].Properties {
					props[k] = v
				}
				props[schemaDefsKey] = defs
				specs[i].Properties = props
			}
		}
	}
	return specs
}

// BuiltinToolNames returns every core tool name the API serves itself. The
// plugin registry protects these names, so an external App can never shadow a
// tool the gateway already answers.
func BuiltinToolNames() []string {
	specs := ToolSpecs(nil)
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Name)
	}
	return names
}

// subscribeConditions states the mode-dependent requirements: a new-session
// subscription needs its setup (with an instruction) and is the only mode with a
// launch budget, while an in-session one carries neither and owns channel and
// behaviors. An explicit mode decides for itself; an omitted mode is the App's
// declared default at the call, so those requirements are derived from the same
// catalog the branches come from instead of a second, hand-kept list of defaults.
func subscribeConditions(catalog model.Catalog) []map[string]any {
	newSession := func() map[string]any {
		return map[string]any{
			"required": []string{"new-session-setup"},
			"not":      map[string]any{"required": []string{"channel"}},
			"properties": map[string]any{
				"new-session-setup": map[string]any{"required": []string{"instruction"}},
				// new-session rejects any behaviors key, empty included, so the
				// published schema forbids the property instead of the value: a
				// schema-valid request can never carry behaviors at all.
				"behaviors": false,
			},
		}
	}
	noSetup := func() map[string]any {
		return map[string]any{
			"not": map[string]any{"required": []string{"new-session-setup"}},
			// launch-budget only ever governs new-session launches, so an
			// in-session request cannot carry the property at all.
			"properties": map[string]any{"launch-budget": false},
		}
	}
	explicitMode := func(mode string) map[string]any {
		return map[string]any{
			"required":   []string{"mode"},
			"properties": map[string]any{"mode": map[string]any{"enum": []string{mode}}},
		}
	}

	conditions := []map[string]any{
		{"if": explicitMode(model.SubscriptionModeNewSession), "then": newSession()},
		{"if": explicitMode(model.SubscriptionModeInSession), "then": noSetup()},
	}
	if catalog == nil {
		// Without a catalog the call folds an omitted mode into in-session, so the
		// published schema refuses the setup the call would refuse too.
		omittedAnyMode := map[string]any{"not": map[string]any{"required": []string{"mode"}}}
		return append(conditions, map[string]any{"if": omittedAnyMode, "then": noSetup()})
	}
	apps := append([]model.App(nil), catalog.Apps()...)
	sort.Slice(apps, func(i, j int) bool { return apps[i].ID < apps[j].ID })
	for _, app := range apps {
		if app.ID == "" || !app.Enabled {
			continue
		}
		// An omitted mode is the App's declared default once the call resolves it,
		// so the schema holds exactly the requirement Call will enforce: a
		// new-session default demands its setup, every other default refuses it.
		then := noSetup()
		if app.Delivery.DefaultMode == model.SubscriptionModeNewSession {
			then = newSession()
		}
		omittedMode := map[string]any{
			"required":   []string{"app"},
			"properties": map[string]any{"app": map[string]any{"enum": []string{app.ID}}},
			"not":        map[string]any{"required": []string{"mode"}},
		}
		conditions = append(conditions, map[string]any{"if": omittedMode, "then": then})
	}
	return conditions
}

// subscribeBranches builds one discriminator branch per catalog app: the branch
// pins the app id and the filter paths (with each path's declared values) that this
// app actually accepts, so the model sees the real enum instead of a hand-copied
// property table. Runtime catalog validation stays authoritative. defs collects
// the shared value/operator schemas every branch references.
func subscribeBranches(catalog model.Catalog, defs map[string]any) []map[string]any {
	if catalog == nil {
		return nil
	}
	apps := append([]model.App(nil), catalog.Apps()...)
	sort.Slice(apps, func(i, j int) bool { return apps[i].ID < apps[j].ID })

	branches := make([]map[string]any, 0, len(apps))
	for _, app := range apps {
		// A disabled or uninstalled app cannot accept a subscription, so its
		// discriminator must not linger in the published schema as a stale branch.
		if app.ID == "" || !app.Enabled {
			continue
		}
		properties := map[string]any{"app": map[string]any{"type": "string", "enum": []string{app.ID}}}
		if len(app.Delivery.Modes) > 0 {
			properties["mode"] = map[string]any{"type": "string", "enum": app.Delivery.Modes}
		}
		if len(app.Fields) > 0 {
			properties["filters"] = filterSchema(app, defs)
		}
		branches = append(branches, map[string]any{"required": []string{"app"}, "properties": properties})
	}
	return branches
}

// filterSchema groups one alternative per declared field instead of one per
// field/operator pair: the path and the allowed operators appear once, and an
// allOf reference to a shared operator profile couples each op to exactly the
// value shape the runtime validator accepts. Value schemas and whole operator
// profiles are interned in $defs, so the 417 valid combinations no longer repeat
// their enums and boilerplate. Validation stays identical to the flat form; only
// the parameter organization changes.
func filterSchema(app model.App, defs map[string]any) map[string]any {
	values := map[string]string{}
	profiles := map[string]string{}
	alternatives := make([]map[string]any, 0, len(app.Fields))
	for _, field := range app.Fields {
		if field.Path == "" {
			continue
		}
		opCases := make([]map[string]any, 0, len(model.ConditionOperatorNames()))
		ops := make([]string, 0, len(model.ConditionOperatorNames()))
		for _, op := range model.ConditionOperatorNames() {
			value, ok := operatorValueSchema(field, op)
			if !ok {
				continue
			}
			ops = append(ops, op)
			valueName := internSchema(defs, values, "v", value)
			opCases = append(opCases, map[string]any{
				"properties": map[string]any{
					"op":    map[string]any{"const": op},
					"value": map[string]any{"$ref": "#/$defs/" + valueName},
				},
			})
		}
		if len(opCases) == 0 {
			continue
		}
		profileName := internSchema(defs, profiles, "p", map[string]any{"oneOf": opCases})
		alternatives = append(alternatives, map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":  map[string]any{"type": "string", "enum": []string{field.Path}},
				"op":    map[string]any{"type": "string", "enum": ops},
				"value": map[string]any{},
			},
			"required":             []string{"path", "op", "value"},
			"additionalProperties": false,
			"allOf":                []any{map[string]any{"$ref": "#/$defs/" + profileName}},
		})
	}
	if len(alternatives) == 0 {
		return map[string]any{"type": "array", "items": genericFilter()}
	}
	return map[string]any{"type": "array", "items": map[string]any{"oneOf": alternatives}}
}

// internSchema stores one schema fragment under a stable content-addressed name
// and returns that name. Names are driven by the shared defs size, so value and
// profile definitions never collide.
func internSchema(defs map[string]any, seen map[string]string, prefix string, fragment any) string {
	raw, err := json.Marshal(fragment)
	if err != nil {
		// The fragments are plain maps/slices/strings built above; this cannot fail.
		panic(err)
	}
	key := string(raw)
	if name, ok := seen[key]; ok {
		return name
	}
	name := prefix + strconv.Itoa(len(defs))
	seen[key] = name
	defs[name] = fragment
	return name
}

// jsonFamily is one scalar JSON family an operator's value must belong to.
type jsonFamily int

const (
	jsonNumberFamily jsonFamily = iota
	jsonStringFamily
)

// operatorValueSchema renders the value schema for one field and operator: the
// intersection of the operator's required shape (an explicit boolean for exists,
// a JSON number for gte/lte, a string for prefix, the field value for eq/in) with
// the field's own declared type and enum. It reports false when that intersection
// is empty, so the alternative is never published. gte/lte therefore stay limited
// to fields that can hold a number and prefix to fields that can hold a string,
// narrowed further to what the enum admits.
func operatorValueSchema(field model.Field, op string) (map[string]any, bool) {
	kind, _ := model.SupportedConditionOp(op)
	switch kind {
	case model.ConditionValueBool:
		// exists carries the predicate itself, not a field value.
		return map[string]any{"type": "boolean"}, true
	case model.ConditionValueNumber:
		return familyValueSchema(field, jsonNumberFamily)
	case model.ConditionValueString:
		return familyValueSchema(field, jsonStringFamily)
	}
	return fieldValueSchema(field, op), true
}

// familyValueSchema intersects one scalar family with a field's declared type and
// enum. A declared enum is the strictest constraint, so when it holds members of
// the family the enum alone is published; otherwise the declared type decides,
// narrowed to "integer" when that is the only numeric type the field allows.
// A field that declares neither a type nor an enum stays open, so the operator's
// own shape is the only constraint.
func familyValueSchema(field model.Field, family jsonFamily) (map[string]any, bool) {
	if len(field.Enum) > 0 {
		members := enumMembersOfFamily(field.Enum, family)
		if len(members) == 0 {
			return nil, false
		}
		return map[string]any{"enum": members}, true
	}
	types := declaredFieldTypes(field)
	familyType := ""
	for _, declared := range types {
		switch family {
		case jsonNumberFamily:
			switch declared {
			case "number":
				familyType = "number"
			case "integer":
				if familyType != "number" {
					familyType = "integer"
				}
			}
		case jsonStringFamily:
			if declared == "string" {
				familyType = "string"
			}
		}
	}
	if len(types) > 0 && familyType == "" {
		return nil, false // the field can never hold a value of this shape
	}
	if familyType == "" {
		familyType = "number"
		if family == jsonStringFamily {
			familyType = "string"
		}
	}
	return map[string]any{"type": familyType}, true
}

// declaredFieldTypes returns a field's declared JSON types, preferring the
// explicit union over the primary type.
func declaredFieldTypes(field model.Field) []string {
	if len(field.Types) > 0 {
		return field.Types
	}
	if field.Type != "" {
		return []string{field.Type}
	}
	return nil
}

// enumMembersOfFamily keeps the enum members whose JSON type belongs to one
// family; null and members of another type never satisfy an ordered or prefix
// value.
func enumMembersOfFamily(values []json.RawMessage, family jsonFamily) []json.RawMessage {
	members := make([]json.RawMessage, 0, len(values))
	for _, value := range values {
		trimmed := bytes.TrimSpace(value)
		if len(trimmed) == 0 {
			continue
		}
		switch family {
		case jsonStringFamily:
			if trimmed[0] == '"' {
				members = append(members, value)
			}
		case jsonNumberFamily:
			if trimmed[0] != '"' && trimmed[0] != 't' && trimmed[0] != 'f' && trimmed[0] != 'n' {
				members = append(members, value)
			}
		}
	}
	return members
}

// fieldValueSchema is the eq/in value schema: the field's declared enum or type
// (scalar for normal fields, preserving array for actual array-typed fields) for
// eq, wrapped in an array for in.
func fieldValueSchema(field model.Field, op string) map[string]any {
	base := map[string]any{}
	switch {
	case len(field.Enum) > 0:
		base["enum"] = field.Enum
	case len(field.Types) == 1:
		base["type"] = field.Types[0]
	case len(field.Types) > 1:
		base["type"] = field.Types
	case field.Type != "":
		base["type"] = field.Type
	}
	if op == "in" {
		inSchema := map[string]any{"type": "array"}
		if len(base) > 0 {
			inSchema["items"] = base
		}
		return inSchema
	}
	return base
}

// genericFilter is the app-independent filter item used when the catalog declares
// no fields for an app: one alternative per supported operator, each carrying the
// value shape the runtime validator requires for that operator.
func genericFilter() map[string]any {
	alternatives := make([]map[string]any, 0, len(model.ConditionOperatorNames()))
	for _, op := range model.ConditionOperatorNames() {
		value, ok := operatorValueSchema(model.Field{}, op)
		if !ok {
			continue
		}
		alternatives = append(alternatives, map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":  map[string]any{"type": "string"},
				"op":    map[string]any{"type": "string", "enum": []string{op}},
				"value": value,
			},
			"required":             []string{"path", "op", "value"},
			"additionalProperties": false,
		})
	}
	return map[string]any{"oneOf": alternatives}
}

// Schema renders the JSON schema of one tool, including its app discriminator
// branches and mode conditions.
func (spec ToolSpec) Schema() map[string]any {
	properties := make(map[string]any, len(spec.Properties)+1)
	var defs map[string]any
	for k, v := range spec.Properties {
		if k == schemaDefsKey {
			if shared, ok := v.(map[string]any); ok {
				defs = shared
			}
			continue
		}
		properties[k] = v
	}
	schema := map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
	if len(defs) > 0 {
		schema[schemaDefsKey] = defs
	}
	if len(spec.Required) > 0 {
		schema["required"] = spec.Required
	}
	if len(spec.Branches) > 0 {
		schema["oneOf"] = spec.Branches
	}
	if len(spec.Conditions) > 0 {
		schema["allOf"] = spec.Conditions
	}
	return schema
}

// Definitions renders the tool definitions served by GET /api/v1/tool-schemas and
// registered by every MCP endpoint, so all hosts derive one schema.
func Definitions(catalog model.Catalog) []map[string]any {
	specs := ToolSpecs(catalog)
	definitions := make([]map[string]any, 0, len(specs))
	seen := make(map[string]bool, len(specs))
	for _, spec := range specs {
		seen[spec.Name] = true
		definitions = append(definitions, map[string]any{
			"name":        spec.Name,
			"description": spec.Description,
			"inputSchema": spec.Schema(),
		})
	}
	if appCatalog, ok := catalog.(model.AppToolCatalog); ok && appCatalog != nil {
		for _, appTool := range appCatalog.AppTools() {
			name := strings.TrimSpace(appTool.Name)
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			definitions = append(definitions, map[string]any{
				"name":        name,
				"description": appTool.Description,
				"inputSchema": appTool.InputSchema,
			})
		}
	}
	return definitions
}

func (t *Tools) Call(ctx context.Context, sessionID, name string, args json.RawMessage) (any, error) {
	// One call authorizes as exactly one session. The caller names it explicitly, or
	// the transport already derived it from the request; a receiver token that arrives
	// with the request is kept as presented and never replaced by the session identity.
	accessCtx := model.AccessContextFrom(ctx)
	if sessionID == "" {
		sessionID = accessCtx.SessionID
	}
	if sessionID == "" {
		return nil, errors.New("AMG Session ID is required")
	}
	accessCtx.SessionID = sessionID
	ctx = model.WithAccessContext(ctx, accessCtx)
	subscriber, err := t.Core.Subscriber(ctx, sessionID)
	if err != nil || subscriber.Kind != "session" {
		return nil, errors.New("unknown AMG Session ID")
	}
	var spec *ToolSpec
	specs := ToolSpecs(nil)
	for i := range specs {
		if specs[i].Name == name {
			spec = &specs[i]
			break
		}
	}
	if spec == nil {
		if appCatalog, ok := t.Catalog.(model.AppToolCatalog); ok && appCatalog != nil {
			var appTool *model.AppToolDefinition
			for _, at := range appCatalog.AppTools() {
				if at.Name == name {
					definition := at
					appTool = &definition
					break
				}
			}
			if appTool != nil {
				if err := validateAppToolArguments(appTool.InputSchema, args); err != nil {
					return nil, err
				}
				// The catalog decided which App owns this tool and which concrete
				// resource it is bound to; Core binds that App, the resource, the
				// registered session and the transport operation into a scope the
				// tool cannot restate. Release retires it when the call returns, so
				// nothing the tool kept stays usable afterwards.
				callCtx := ctx
				if resourceID := strings.TrimSpace(appTool.ResourceID); resourceID != "" {
					resourceAccess := model.AccessContextFrom(ctx)
					resourceAccess.ResourceID = resourceID
					callCtx = model.WithAccessContext(ctx, resourceAccess)
				}
				scope, err := t.Core.ToolCall(callCtx, appTool.App)
				if err != nil {
					return nil, err
				}
				defer scope.Release()
				return appCatalog.CallAppTool(ctx, model.AppToolCall{Name: name, App: appTool.App, Scope: scope}, args)
			}
		}
		return nil, fmt.Errorf("unknown tool %q", name)
	}
	var fields map[string]json.RawMessage
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	if err := json.Unmarshal(args, &fields); err != nil || fields == nil {
		return nil, errors.New("arguments must be a JSON object")
	}
	for k := range fields {
		if _, ok := spec.Properties[k]; !ok {
			return nil, fmt.Errorf("unknown argument %q", k)
		}
	}
	for _, k := range spec.Required {
		if _, ok := fields[k]; !ok {
			return nil, fmt.Errorf("missing argument %q", k)
		}
	}
	switch name {
	case "amg_apps":
		return t.Core.Apps(ctx, sessionID)
	case "amg_runtimes":
		return t.Core.Runtimes(), nil
	case "amg_session_facts":
		// The calling session is the only subject: the tool takes no id, so a
		// caller cannot ask for another session's owner or endpoint facts.
		fact, err := t.Core.SessionFact(ctx, sessionID)
		if err != nil {
			return nil, err
		}
		activeSubs := 0
		if subs, subsErr := t.Core.SubscriptionsForSubscriber(ctx, sessionID); subsErr == nil {
			now := time.Now().UTC()
			for _, sub := range subs {
				if sub.Mode != model.SubscriptionModeInSession || sub.OwnerID != sessionID || !sub.Enabled || sub.Status != model.SubscriptionStatusActive {
					continue
				}
				if sub.Deadline != "" {
					if dl, dlErr := time.Parse(time.RFC3339Nano, sub.Deadline); dlErr == nil && !dl.After(now) {
						continue
					}
				}
				activeSubs++
			}
		}
		return sessionFactsAnswer{Session: sessionFactsWire{
			ID:                  fact.SessionID,
			Kind:                "session",
			OwnerID:             fact.OwnerID,
			Status:              fact.Status,
			EndpointOnline:      fact.EndpointOnline,
			LeaseExpiresAt:      fact.EndpointLeaseExpiresAt,
			RegisteredAt:        fact.RegisteredAt,
			LastHeartbeatAt:     fact.LastHeartbeatAt,
			ActiveSubscriptions: activeSubs,
		}}, nil
	case "amg_channels":
		return t.Core.BotChannels(ctx)
	case "amg_app":
		var p struct {
			AppID      string `json:"app_id"`
			Cursor     string `json:"cursor"`
			Limit      int    `json:"limit"`
			Scope      string `json:"scope"`
			ResourceID string `json:"resource_id"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.Limit == 0 {
			p.Limit = 30
		}
		if p.Limit < 1 || p.Limit > 100 {
			return nil, errors.New("limit must be between 1 and 100")
		}
		access := model.AccessContextFrom(ctx)
		access.ResourceID = p.ResourceID
		ctx = model.WithAccessContext(ctx, access)
		switch p.Scope {
		case "", "received":
			return t.Core.Events(ctx, sessionID, p.AppID, p.Cursor, p.Limit)
		case "retained":
			return t.Core.EventsRetained(ctx, sessionID, p.AppID, p.Cursor, p.Limit)
		default:
			return nil, fmt.Errorf("scope must be \"received\" or \"retained\", got %q", p.Scope)
		}
	case "amg_open":
		var p struct {
			EventID string   `json:"event_id"`
			Fields  []string `json:"fields"`
			Offset  int      `json:"offset"`
			Limit   int      `json:"limit"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.Limit == 0 {
			p.Limit = 4000
		}
		if p.Offset < 0 || p.Limit < 1 || p.Limit > 20000 {
			return nil, errors.New("invalid detail page")
		}
		for _, path := range p.Fields {
			if path == "" || strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") || strings.Contains(path, "..") {
				return nil, fmt.Errorf("invalid field path %q", path)
			}
		}
		detail, err := t.Core.Detail(ctx, sessionID, p.EventID, false)
		if err != nil {
			return nil, err
		}
		b, err := json.Marshal(detail.Event)
		if err != nil {
			return nil, err
		}
		if len(p.Fields) > 0 {
			// UseNumber keeps opaque business identifiers that arrive as numbers in
			// their exact lexical form: decoding to float64 would round anything
			// past 2^53 and re-marshal a wrong value.
			decoder := json.NewDecoder(bytes.NewReader(b))
			decoder.UseNumber()
			var object any
			if err = decoder.Decode(&object); err != nil {
				return nil, err
			}
			selected := make(map[string]any, len(p.Fields))
			for _, path := range p.Fields {
				v, ok := lookup(object, path)
				if !ok {
					return nil, fmt.Errorf("field %q does not exist", path)
				}
				selected[path] = v
			}
			b, err = json.Marshal(selected)
			if err != nil {
				return nil, err
			}
		}
		runes := []rune(string(b))
		if p.Offset > len(runes) {
			return nil, errors.New("offset exceeds detail length")
		}
		end := min(len(runes), p.Offset+p.Limit)
		detail, err = t.Core.Detail(ctx, sessionID, p.EventID, true)
		if err != nil {
			return nil, err
		}
		result := map[string]any{"event_id": p.EventID, "state": detail.State, "behavior_results": detail.BehaviorResults, "content": string(runes[p.Offset:end]), "offset": p.Offset, "total_chars": len(runes), "has_more": end < len(runes)}
		if end < len(runes) {
			result["next_offset"] = end
		}
		return result, nil
	case "amg_notifications":
		return t.Core.Notifications(ctx, sessionID)
	case "amg_clear":
		var p model.ClearRequest
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.Target != "notifications" && p.Target != "badges" {
			return nil, errors.New("target must be notifications or badges")
		}
		if err := t.Core.Clear(ctx, sessionID, p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	case "amg_wait":
		var p struct {
			TimeoutMS int `json:"timeout_ms"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.TimeoutMS == 0 {
			p.TimeoutMS = 30000
		}
		if p.TimeoutMS < 1 || p.TimeoutMS > 300000 {
			return nil, errors.New("timeout_ms must be between 1 and 300000")
		}
		return t.Core.Wait(ctx, sessionID, time.Duration(p.TimeoutMS)*time.Millisecond)
	case "amg_subscribe":
		if rawID, ok := fields["id"]; ok && bytes.Equal(bytes.TrimSpace(rawID), []byte("null")) {
			return nil, errors.New("id must be a string")
		}
		var p model.Subscription
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, fmt.Errorf("invalid amg_subscribe arguments: %w", err)
		}
		// An omitted mode carries no preference, and validateSubscribeArguments
		// below folds it into in-session, so the App's declared default is applied
		// first, the same rule the configuration path applies.
		if strings.TrimSpace(p.Mode) == "" && t.Catalog != nil {
			for _, app := range t.Catalog.Apps() {
				if app.ID == strings.TrimSpace(p.App) {
					p.Mode = app.Delivery.DefaultMode
					break
				}
			}
		}
		if err := validateSubscribeArguments(fields, &p); err != nil {
			return nil, err
		}
		// enable-notify: null carries no preference, unlike an explicit false, so
		// only a non-null value may set the explicit marker.
		if raw, ok := fields["enable-notify"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			p.ExplicitNotify = &p.EnableNotify
		}
		// A tool call always writes on behalf of the calling session, and always
		// creates an enabled subscription: enabling and disabling is a configuration
		// operation outside the agent tool surface.
		p.CreatedBySessionID = sessionID
		p.OwnerID = ""
		p.Enabled = true
		p.CreatedAt = time.Time{}
		p.Delivery = nil
		return t.Core.CreateSubscription(ctx, p)
	case "amg_subscriptions":
		return t.Core.SubscriptionsForSubscriber(ctx, sessionID)
	case "amg_unsubscribe":
		var p struct {
			SubscriptionID string `json:"subscription_id"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if strings.TrimSpace(p.SubscriptionID) == "" {
			return nil, errors.New("subscription_id is required")
		}
		if err := t.Core.Unsubscribe(ctx, sessionID, p.SubscriptionID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true}, nil
	case "amg_send":
		var rawMap map[string]json.RawMessage
		if err := json.Unmarshal(args, &rawMap); err != nil {
			return nil, err
		}
		rejectedParams := []string{"app", "channel", "dedup_key", "mentions", "from", "reply_to", "correlation_id"}
		for _, param := range rejectedParams {
			if _, exists := rawMap[param]; exists {
				return nil, fmt.Errorf("parameter %q is not accepted: amg_send takes format, target, title, content, data, and optional mode/message_id/reply_to_event_id/reply_in_thread/render_mode/card_spec/card; from and reply_to derive from the registered session, and correlation_id is filled by Task", param)
			}
		}

		var p model.SendRequest
		var cardBytes, cardSpecBytes json.RawMessage
		_, hasRawCard := rawMap["card"]
		_, hasRawCardSpec := rawMap["card_spec"]
		if hasRawCard {
			var err error
			cardBytes, err = parseSendJSONObjectParam("card", rawMap["card"])
			if err != nil {
				return nil, err
			}
		}
		if hasRawCardSpec {
			var err error
			cardSpecBytes, err = parseSendJSONObjectParam("card_spec", rawMap["card_spec"])
			if err != nil {
				return nil, err
			}
		}
		if hasRawCard || hasRawCardSpec {
			// Temporarily decode the remaining fields without failing on stringified card/card_spec.
			sanitized := make(map[string]json.RawMessage, len(rawMap))
			for k, v := range rawMap {
				if k != "card" && k != "card_spec" {
					sanitized[k] = v
				}
			}
			repacked, err := json.Marshal(sanitized)
			if err != nil {
				return nil, err
			}
			if err := json.Unmarshal(repacked, &p); err != nil {
				return nil, err
			}
			p.Card = cardBytes
			p.CardSpec = cardSpecBytes
		} else if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.Format != "amg.message.v1" {
			return nil, fmt.Errorf("unsupported format %q: must be amg.message.v1", p.Format)
		}
		if strings.TrimSpace(p.Target) == "" {
			return nil, errors.New("target is required")
		}
		if rawTitle, ok := rawMap["title"]; ok && !bytes.Equal(bytes.TrimSpace(rawTitle), []byte("null")) {
			var titleStr string
			if err := json.Unmarshal(rawTitle, &titleStr); err != nil {
				return nil, errors.New("title must be a string")
			}
		}
		if rawMode, ok := rawMap["mode"]; ok {
			var modeStr string
			if bytes.Equal(bytes.TrimSpace(rawMode), []byte("null")) || json.Unmarshal(rawMode, &modeStr) != nil {
				return nil, errors.New("mode must be \"send\", \"reply\", or \"update\"")
			}
		}
		if rawMessageID, ok := rawMap["message_id"]; ok {
			var msgIDStr string
			if bytes.Equal(bytes.TrimSpace(rawMessageID), []byte("null")) || json.Unmarshal(rawMessageID, &msgIDStr) != nil {
				return nil, errors.New("message_id must be a string")
			}
			if strings.TrimSpace(msgIDStr) == "" {
				return nil, errors.New("message_id must not be empty")
			}
		}
		if rawReplyEvent, ok := rawMap["reply_to_event_id"]; ok {
			var eventStr string
			if bytes.Equal(bytes.TrimSpace(rawReplyEvent), []byte("null")) || json.Unmarshal(rawReplyEvent, &eventStr) != nil {
				return nil, errors.New("reply_to_event_id must be a string")
			}
		}
		if rawReplyInThread, ok := rawMap["reply_in_thread"]; ok {
			var inThread bool
			if bytes.Equal(bytes.TrimSpace(rawReplyInThread), []byte("null")) || json.Unmarshal(rawReplyInThread, &inThread) != nil {
				return nil, errors.New("reply_in_thread must be a boolean")
			}
		}
		if rawRenderMode, ok := rawMap["render_mode"]; ok {
			var renderStr string
			if bytes.Equal(bytes.TrimSpace(rawRenderMode), []byte("null")) || json.Unmarshal(rawRenderMode, &renderStr) != nil {
				return nil, errors.New("render_mode must be \"card\" or \"text\"")
			}
		}
		if len(p.Card) > 0 && len(p.CardSpec) > 0 {
			return nil, errors.New("card_spec cannot be combined with card")
		}
		effectiveMode := strings.TrimSpace(p.Mode)
		if effectiveMode == "" && strings.TrimSpace(p.MessageID) != "" && strings.TrimSpace(p.ReplyToEventID) == "" {
			effectiveMode = "update"
		}
		hasCardPayload := len(p.Card) > 0 || len(p.CardSpec) > 0
		if rawContent, ok := rawMap["content"]; ok {
			if bytes.Equal(bytes.TrimSpace(rawContent), []byte("null")) {
				return nil, errors.New("content is required")
			}
		} else if effectiveMode != "update" && !hasCardPayload {
			return nil, errors.New("content, card_spec, or card is required")
		}
		if effectiveMode == "update" {
			if strings.TrimSpace(p.MessageID) == "" {
				return nil, errors.New("message_id is required when mode is \"update\"")
			}
			if !hasCardPayload {
				return nil, errors.New("card_spec or card is required when mode is \"update\"")
			}
		}
		if rawData, ok := rawMap["data"]; ok {
			trimmed := strings.TrimSpace(string(rawData))
			if trimmed == "null" || (!strings.HasPrefix(trimmed, "{") || !strings.HasSuffix(trimmed, "}")) {
				return nil, errors.New("data must be a JSON object")
			}
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(rawData, &obj); err != nil || obj == nil {
				return nil, errors.New("data must be a JSON object")
			}
			p.Data = json.RawMessage(trimmed)
		} else {
			p.Data = json.RawMessage("{}")
		}

		outcome, err := t.Core.SendWithOutcome(ctx, sessionID, p)
		if err != nil {
			if errors.Is(err, core.ErrInvalid) && strings.Contains(err.Error(), "does not resolve to an App") {
				if resolver, ok := t.Catalog.(interface {
					ResolveInbox(string, string, string) (model.AppResource, error)
				}); ok {
					if _, rErr := resolver.ResolveInbox(p.Target, sessionID, strings.TrimSpace(subscriber.OwnerID)); errors.Is(rErr, model.ErrAmbiguous) {
						return nil, rErr
					}
				}
				if _, rErr := t.Core.ResolveResource(ctx, "", p.Target); errors.Is(rErr, model.ErrAmbiguous) {
					return nil, rErr
				}
			}
			return nil, err
		}
		if outcome.Receipt != nil {
			return outcome.Receipt, nil
		}
		if outcome.Event == nil {
			return nil, errors.New("amg_send produced neither an event nor a delivery receipt")
		}
		return publishAdmission(t.Core, ctx, *outcome.Event), nil
	case "amg_catalog":
		var p struct {
			AppID string `json:"app_id"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		apps, err := t.Core.CatalogApps(ctx)
		if err != nil {
			return nil, err
		}
		if p.AppID == "" {
			return apps, nil
		}
		for _, app := range apps {
			if app.ID == p.AppID {
				return app, nil
			}
		}
		return nil, errors.New("unknown app")
	case "amg_validate":
		var p struct {
			AppID      string                     `json:"app_id"`
			Conditions []model.Condition          `json:"conditions"`
			TemplateID string                     `json:"template_id"`
			Parameters map[string]json.RawMessage `json:"parameters"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		if p.TemplateID != "" {
			if _, ok := fields["conditions"]; ok {
				return nil, errors.New("conditions and template_id are mutually exclusive")
			}
			expander, ok := t.Catalog.(interface {
				ExpandTemplate(string, string, map[string]json.RawMessage) ([]model.Condition, error)
			})
			if !ok {
				return nil, errors.New("catalog does not support parameterized templates")
			}
			conditions, err := expander.ExpandTemplate(p.AppID, p.TemplateID, p.Parameters)
			if err != nil {
				return nil, err
			}
			return map[string]any{"valid": true, "conditions": conditions}, nil
		}
		if _, ok := fields["parameters"]; ok {
			return nil, errors.New("parameters requires template_id")
		}
		if _, ok := fields["conditions"]; !ok {
			return nil, errors.New("conditions or template_id is required")
		}
		if err := t.Catalog.Validate(p.AppID, p.Conditions); err != nil {
			return nil, err
		}
		return map[string]any{"valid": true, "conditions": p.Conditions}, nil
	case "amg_group_create":
		var p model.GroupCreateRequest
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		p.CreatedBySession = sessionID
		p.CreatedByOwner = strings.TrimSpace(subscriber.OwnerID)
		return t.Core.CreateGroup(ctx, p)
	case "amg_group_list":
		var p struct {
			Kind   string `json:"kind"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		groups, err := t.Core.ListGroups(ctx, model.GroupListFilter{
			Kind:            p.Kind,
			Status:          p.Status,
			MemberSessionID: sessionID,
			MemberOwnerID:   strings.TrimSpace(subscriber.OwnerID),
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"groups": groups}, nil
	case "amg_group_members":
		var p model.GroupMembersUpdateRequest
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		grp, primaryMember, _, isCreator, err := t.authorizeGroupAccess(ctx, p.GroupID, sessionID, subscriber)
		if err != nil {
			return nil, err
		}
		if primaryMember == nil && !isCreator {
			return nil, fmt.Errorf("%w: caller is not a member or creator of group %q", core.ErrForbidden, grp.ID)
		}
		p.GroupID = grp.ID
		p.Replace = false
		p.Members = nil
		return t.Core.UpdateGroupMembers(ctx, p)
	case "amg_group_post":
		var p model.GroupPostRequest
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		grp, primaryMember, owned, _, err := t.authorizeGroupAccess(ctx, p.GroupID, sessionID, subscriber)
		if err != nil {
			return nil, err
		}
		if len(owned) == 0 || primaryMember == nil {
			return nil, fmt.Errorf("%w: calling session is not a member of group %q", core.ErrForbidden, grp.ID)
		}
		senderHandle := strings.ToLower(strings.TrimSpace(p.SenderHandle))
		if senderHandle == "" {
			senderHandle = primaryMember.Handle
		} else if _, ok := owned[senderHandle]; !ok {
			return nil, fmt.Errorf("%w: calling session cannot post as group handle %q", core.ErrForbidden, senderHandle)
		}
		p.GroupID = grp.ID
		p.SenderHandle = senderHandle
		p.SenderSessionID = sessionID
		p.SenderOwnerID = strings.TrimSpace(subscriber.OwnerID)
		p.TrustedManagement = false
		p.BypassStop = false
		return t.Core.PostGroupMessage(ctx, p)
	case "amg_group_messages":
		var p struct {
			GroupID      string `json:"group_id"`
			TargetHandle string `json:"target_handle"`
			AfterSeq     int64  `json:"after_seq"`
			Limit        int    `json:"limit"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		grp, primaryMember, _, isCreator, err := t.authorizeGroupAccess(ctx, p.GroupID, sessionID, subscriber)
		if err != nil {
			return nil, err
		}
		if primaryMember == nil && !isCreator {
			return nil, fmt.Errorf("%w: caller is not a member or creator of group %q", core.ErrForbidden, grp.ID)
		}
		target := strings.TrimSpace(p.TargetHandle)
		if target == "" && primaryMember != nil {
			target = primaryMember.Handle
		}
		return t.Core.ListGroupMessages(ctx, grp.ID, target, p.AfterSeq, p.Limit)
	case "amg_group_stop":
		var p struct {
			GroupID string `json:"group_id"`
			Stopped *bool  `json:"stopped"`
			By      string `json:"by"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		stopped := true
		if p.Stopped != nil {
			stopped = *p.Stopped
		}
		if !stopped {
			return nil, fmt.Errorf("%w: only trusted human management API can clear a group stop", core.ErrForbidden)
		}
		grp, primaryMember, _, isCreator, err := t.authorizeGroupAccess(ctx, p.GroupID, sessionID, subscriber)
		if err != nil {
			return nil, err
		}
		if primaryMember == nil && !isCreator {
			return nil, fmt.Errorf("%w: caller is not a member or creator of group %q", core.ErrForbidden, grp.ID)
		}
		by := callerGroupAttribution(p.By, primaryMember, subscriber.OwnerID, sessionID)
		return t.Core.SetGroupStopped(ctx, grp.ID, true, by)
	case "amg_group_close":
		var p struct {
			GroupID string `json:"group_id"`
			Reason  string `json:"reason"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		grp, primaryMember, _, isCreator, err := t.authorizeGroupAccess(ctx, p.GroupID, sessionID, subscriber)
		if err != nil {
			return nil, err
		}
		if primaryMember == nil && !isCreator {
			return nil, fmt.Errorf("%w: caller is not a member or creator of group %q", core.ErrForbidden, grp.ID)
		}
		by := callerGroupAttribution("", primaryMember, subscriber.OwnerID, sessionID)
		return t.Core.CloseGroup(ctx, grp.ID, by, p.Reason)
	case "amg_dm_open":
		var p struct {
			Peer     string         `json:"peer"`
			ID       string         `json:"id"`
			Title    string         `json:"title"`
			Metadata map[string]any `json:"metadata"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		peerA := callerDMPeer(sessionID, subscriber)
		peerB, err := t.Core.ResolveDMPeer(ctx, p.Peer)
		if err != nil {
			return nil, err
		}
		return t.Core.OpenDM(ctx, sessionID, model.DMOpenRequest{
			ID:       p.ID,
			PeerA:    peerA,
			PeerB:    peerB,
			Title:    p.Title,
			Metadata: p.Metadata,
		})
	case "amg_dm_list":
		var p struct {
			Status string `json:"status"`
			Peer   string `json:"peer"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		dms, err := t.Core.ListDMs(ctx, sessionID, model.DMListFilter{
			Status: p.Status,
			Peer:   p.Peer,
		})
		if err != nil {
			return nil, err
		}
		if dms == nil {
			dms = []model.DM{}
		}
		return map[string]any{"dms": dms}, nil
	case "amg_dm_send":
		var p struct {
			DMID     string         `json:"dm_id"`
			Peer     string         `json:"peer"`
			Body     string         `json:"body"`
			Metadata map[string]any `json:"metadata"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		dmID, peer, err := dmTargetFromArgs(p.DMID, p.Peer)
		if err != nil {
			return nil, err
		}
		return t.Core.SendDMMessage(ctx, sessionID, model.DMSendRequest{
			DMID:        dmID,
			Peer:        peer,
			Body:        p.Body,
			Metadata:    p.Metadata,
			OperationID: strings.TrimSpace(model.AccessContextFrom(ctx).OperationID),
		})
	case "amg_dm_messages":
		var p struct {
			DMID     string `json:"dm_id"`
			Peer     string `json:"peer"`
			AfterSeq int64  `json:"after_seq"`
			Limit    int    `json:"limit"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		dmID, peer, err := dmTargetFromArgs(p.DMID, p.Peer)
		if err != nil {
			return nil, err
		}
		if p.AfterSeq < 0 {
			return nil, fmt.Errorf("%w: after_seq must be >= 0", core.ErrInvalid)
		}
		if _, hasLimit := fields["limit"]; hasLimit && (p.Limit < 1 || p.Limit > 200) {
			return nil, fmt.Errorf("%w: limit must be between 1 and 200", core.ErrInvalid)
		}
		idOrPeer := dmID
		if idOrPeer == "" {
			idOrPeer = peer
		}
		return t.Core.ListDMMessages(ctx, sessionID, idOrPeer, p.AfterSeq, p.Limit)
	case "amg_dm_close":
		var p struct {
			DMID   string `json:"dm_id"`
			Peer   string `json:"peer"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		dmID, peer, err := dmTargetFromArgs(p.DMID, p.Peer)
		if err != nil {
			return nil, err
		}
		idOrPeer := dmID
		if idOrPeer == "" {
			idOrPeer = peer
		}
		return t.Core.CloseDM(ctx, sessionID, idOrPeer, "", p.Reason)
	case "amg_agent_claim":
		var p struct {
			Name                 string `json:"name"`
			MigrateSubscriptions *bool  `json:"migrate_subscriptions,omitempty"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		return t.Core.AttachSessionAgent(ctx, sessionID, p.Name, core.AttachSessionAgentOptions{
			MigrateSubscriptions: p.MigrateSubscriptions,
		})
	case "amg_resource_bind":
		var p struct {
			AppID      string `json:"app_id"`
			ResourceID string `json:"resource_id"`
		}
		if err := json.Unmarshal(args, &p); err != nil {
			return nil, err
		}
		return t.Core.ClaimAppResource(ctx, sessionID, p.AppID, p.ResourceID)
	}
	return nil, errors.New("unhandled tool")
}

func (t *Tools) authorizeGroupAccess(ctx context.Context, groupID, sessionID string, subscriber model.Subscriber) (model.Group, *model.GroupMember, map[string]model.GroupMember, bool, error) {
	grp, err := t.Core.GetGroup(ctx, groupID)
	if err != nil {
		return model.Group{}, nil, nil, false, err
	}
	ownerID := strings.TrimSpace(subscriber.OwnerID)
	isCreator := grp.CreatedBySession == sessionID || (ownerID != "" && grp.CreatedByOwner == ownerID)
	owned := make(map[string]model.GroupMember)
	var primary *model.GroupMember
	var ownerFallback *model.GroupMember
	for i := range grp.Members {
		m := grp.Members[i]
		if m.SessionID != "" && m.SessionID == sessionID {
			owned[m.Handle] = m
			if primary == nil {
				copied := m
				primary = &copied
			}
		} else if m.OwnerID != "" && ownerID != "" && m.OwnerID == ownerID {
			owned[m.Handle] = m
			if ownerFallback == nil {
				copied := m
				ownerFallback = &copied
			}
		}
	}
	if primary == nil {
		primary = ownerFallback
	}
	return grp, primary, owned, isCreator, nil
}

func dmTargetFromArgs(dmID, peer string) (string, string, error) {
	dmID = strings.TrimSpace(dmID)
	peer = strings.TrimSpace(peer)
	if dmID != "" && peer != "" {
		return "", "", fmt.Errorf("%w: specify either dm_id or peer, not both", core.ErrInvalid)
	}
	if dmID == "" && peer == "" {
		return "", "", fmt.Errorf("%w: dm_id or peer is required", core.ErrInvalid)
	}
	return dmID, peer, nil
}

func callerGroupAttribution(rawBy string, member *model.GroupMember, ownerID, sessionID string) string {
	by := strings.TrimSpace(rawBy)
	if by != "" && !strings.EqualFold(by, "human") {
		return by
	}
	if member != nil {
		return member.Handle
	}
	if owner := strings.TrimSpace(ownerID); owner != "" {
		return owner
	}
	return sessionID
}

// validateAppToolArguments holds one app-provided tool to the schema the app declared:
// the same argument-shape check the built-in tools get, derived from the definition
// the app publishes instead of a hand-written property table.
func validateAppToolArguments(schema map[string]any, args json.RawMessage) error {
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(args, &fields); err != nil || fields == nil {
		return errors.New("arguments must be a JSON object")
	}
	if schema == nil {
		return nil
	}
	if props, ok := schema["properties"].(map[string]any); ok {
		for k := range fields {
			if _, ok := props[k]; !ok {
				return fmt.Errorf("unknown argument %q", k)
			}
		}
	}
	if reqs, ok := schema["required"].([]string); ok {
		for _, k := range reqs {
			if _, ok := fields[k]; !ok {
				return fmt.Errorf("missing argument %q", k)
			}
		}
	} else if reqsAny, ok := schema["required"].([]any); ok {
		for _, r := range reqsAny {
			if k, ok := r.(string); ok {
				if _, ok := fields[k]; !ok {
					return fmt.Errorf("missing argument %q", k)
				}
			}
		}
	}
	return nil
}

// validateSubscribeArguments rejects the mode/field combinations the schema declares
// impossible, and the one launch field a model may never supply: args are inherited
// from existing configuration, so an unknown or misplaced key is an error instead of
// a silently ignored field.
func validateSubscribeArguments(fields map[string]json.RawMessage, p *model.Subscription) error {
	mode, err := normalizeSubscribeMode(p.Mode)
	if err != nil {
		return err
	}
	p.Mode = mode

	if raw, ok := fields["once"]; ok && string(raw) == "null" {
		return errors.New("once must be a boolean, got null")
	}
	if raw, ok := fields["deadline"]; ok {
		if string(raw) == "null" {
			return errors.New("deadline must be an RFC3339 timestamp, got null")
		}
		var literal string
		if err := json.Unmarshal(raw, &literal); err == nil && strings.TrimSpace(literal) == "" {
			return errors.New("deadline must be an RFC3339 timestamp; omit the field to state no deadline")
		}
	}
	_, hasSetup := fields["new-session-setup"]
	_, hasBudget := fields["launch-budget"]
	_, hasDelivery := fields["delivery-policy"]
	if hasSetup && p.NewSessionSetup == nil {
		return errors.New("new-session-setup must be a JSON object")
	}
	if hasBudget && p.LaunchBudget == nil {
		return errors.New("launch-budget must be a JSON object")
	}
	if hasDelivery && p.DeliveryPolicy == nil {
		return errors.New("delivery-policy must be a JSON object")
	}
	// Delivery state is read-only output of a listing; accepting it on a write
	// would let a caller believe it configured something it never can.
	if _, ok := fields["delivery"]; ok {
		return errors.New("delivery is read-only listing state and cannot be set on a subscription")
	}
	if hasSetup {
		var setupFields map[string]json.RawMessage
		if err := json.Unmarshal(fields["new-session-setup"], &setupFields); err != nil {
			return fmt.Errorf("new-session-setup must be a JSON object: %w", err)
		}
		for key := range setupFields {
			switch key {
			case "runtime", "harness", "workspace", "instruction":
			default:
				return fmt.Errorf("unknown argument \"new-session-setup.%s\": launch args come from the Agent settings", key)
			}
		}
	}

	if mode == model.SubscriptionModeNewSession {
		if _, ok := fields["channel"]; ok {
			return errors.New("channel is only valid for in-session subscriptions")
		}
		if _, ok := fields["behaviors"]; ok {
			return errors.New("behaviors are only valid for in-session subscriptions")
		}
		if !hasSetup {
			return errors.New("mode=new-session requires new-session-setup with a non-empty instruction")
		}
		return nil
	}
	if hasSetup {
		return errors.New("new-session-setup is only valid with mode=new-session")
	}
	if hasBudget {
		return errors.New("launch-budget is only valid with mode=new-session")
	}
	return nil
}

func normalizeSubscribeMode(mode string) (string, error) {
	switch strings.TrimSpace(mode) {
	case "", model.SubscriptionModeInSession:
		return model.SubscriptionModeInSession, nil
	case model.SubscriptionModeNewSession:
		return model.SubscriptionModeNewSession, nil
	default:
		return "", fmt.Errorf("mode must be %q or %q, got %q", model.SubscriptionModeInSession, model.SubscriptionModeNewSession, mode)
	}
}

func lookup(value any, path string) (any, bool) {
	for _, part := range strings.Split(path, ".") {
		switch v := value.(type) {
		case map[string]any:
			var ok bool
			value, ok = v[part]
			if !ok {
				return nil, false
			}
		case []any:
			i, err := strconv.Atoi(part)
			if err != nil || i < 0 || i >= len(v) {
				return nil, false
			}
			value = v[i]
		default:
			return nil, false
		}
	}
	return value, true
}

// NewMCP builds the stdio/HTTP MCP server from the same definitions the Gateway
// serves, so its tool list can never drift from GET /api/v1/tool-schemas.
func NewMCP(call func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error), catalog model.Catalog) (*mcp.Server, error) {
	publisher, err := NewMCPPublisher(call, catalog)
	if err != nil {
		return nil, err
	}
	return publisher.Server(), nil
}

// NewMCPPublisher builds the MCP server every endpoint serves together with the
// publisher that republishes its tool list. A Gateway keeps one publisher for the
// life of the process, so a plugin installed, enabled or uninstalled after startup is
// offered to clients as the live catalog instead of the startup definitions.
// DefaultMCPInstructions is the unified instructions string provided in mcp.ServerOptions.
const DefaultMCPInstructions = "AMG (Agent Message Gateway) provides cross-agent and inbox messaging.\n" +
	"Message reception: create or discover a named Inbox, then subscribe using its bearer token and matching registered owner/Harness/workspace profile. Registration creates no Inbox subscriptions; session.<id> and agent.<owner> destinations are retired.\n" +
	"Viewing messages: use amg_open to view full event details and mark them as seen for the current session; use amg_notifications to check unread notification summaries.\n" +
	"Task collaboration: use amg_task_create for one receiver, amg_task_update for lifecycle, and amg_task_message for the exact initiating and accepting sessions while the Task is accepted.\n" +
	"Read semantics: amg_open marks events as seen; amg_clear clears badges or notifications without deleting events.\n" +
	"Timely notifications: use amg_subscribe with enable-notify=true and amg_wait to receive real-time notifications."

// NewMCPPublisher builds the MCP server every endpoint serves together with the
// publisher that republishes its tool list. A Gateway keeps one publisher for the
// life of the process, so a plugin installed, enabled or uninstalled after startup is
// offered to clients as the live catalog instead of the startup definitions.
func NewMCPPublisher(call func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error), catalog model.Catalog) (*ToolPublisher, error) {
	opts := &mcp.ServerOptions{Instructions: DefaultMCPInstructions}
	publisher := &ToolPublisher{server: mcp.NewServer(&mcp.Implementation{Name: "amg", Version: "0.1.0"}, opts), call: call}
	if err := publisher.Publish(Definitions(catalog)); err != nil {
		return nil, err
	}
	return publisher, nil
}

// NewMCPFromDefinitions registers exactly the definitions a Gateway serves.
func NewMCPFromDefinitions(definitions []map[string]any, call func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error)) (*mcp.Server, error) {
	opts := &mcp.ServerOptions{Instructions: DefaultMCPInstructions}
	server := mcp.NewServer(&mcp.Implementation{Name: "amg", Version: "0.1.0"}, opts)
	publisher := &ToolPublisher{server: server, call: call}
	if err := publisher.Publish(definitions); err != nil {
		return nil, err
	}
	return server, nil
}

// ToolPublisher owns the tool list one running MCP server offers. Publishing replaces
// the definitions through the SDK's own add/remove APIs, so every connected client is
// told the tool list changed while the server instance and the header-derived session
// metadata stay untouched. The subscribe properties are never copied: each publish
// re-derives them from the catalog.
type ToolPublisher struct {
	server *mcp.Server
	call   func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error)
	mu     sync.Mutex
	names  []string
}

// Server returns the MCP server this publisher serves and republishes.
func (p *ToolPublisher) Server() *mcp.Server { return p.server }

// Publish replaces the served tools with definitions. Every definition is validated
// before the list is touched, so invalid definitions fail explicitly and leave the
// previously published tools in place: a catalog change never yields a partial list.
// Tools the new list no longer declares are removed through the SDK.
func (p *ToolPublisher) Publish(definitions []map[string]any) error {
	tools := make([]*mcp.Tool, 0, len(definitions))
	for _, definition := range definitions {
		tool, err := serveDefinition(definition)
		if err != nil {
			return err
		}
		tools = append(tools, tool)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	declared := make(map[string]bool, len(tools))
	for _, tool := range tools {
		if declared[tool.Name] {
			return fmt.Errorf("duplicate tool %q", tool.Name)
		}
		declared[tool.Name] = true
	}
	stale := make([]string, 0, len(p.names))
	for _, name := range p.names {
		if !declared[name] {
			stale = append(stale, name)
		}
	}
	if len(stale) > 0 {
		p.server.RemoveTools(stale...)
	}
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		p.server.AddTool(tool, toolHandler(tool.Name, p.call))
		names = append(names, tool.Name)
	}
	p.names = names
	return nil
}

// serveDefinition decodes one served definition into the SDK tool it registers. A
// definition without a name or without an object input schema is refused instead of
// being registered half-formed.
func serveDefinition(definition map[string]any) (*mcp.Tool, error) {
	name, _ := definition["name"].(string)
	if name == "" {
		return nil, errors.New("tool definition is missing a name")
	}
	description, _ := definition["description"].(string)
	schema, ok := definition["inputSchema"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("tool %q is missing an input schema", name)
	}
	if schema["type"] != "object" {
		return nil, fmt.Errorf("tool %q must declare an object input schema", name)
	}
	return &mcp.Tool{Name: name, Description: description, InputSchema: schema}, nil
}

// toolHandler adapts one tool name to the shared caller, so a republished tool keeps
// exactly the request metadata and error shape of the initially registered one.
func toolHandler(name string, call func(context.Context, *mcp.CallToolRequest, string, json.RawMessage) (any, error)) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		value, err := call(ctx, req, name, req.Params.Arguments)
		if err != nil {
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, nil
		}
		b, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, nil
	}
}

// sessionFactsAnswer is the published shape of the amg_session_facts tool: one
// object under "session", always the caller's own, with the exact field names a
// host probes for (id, kind, owner_id, status, endpoint_online,
// lease_expires_at, registered_at). The internal SessionFact carries more; the
// wire answer stays narrow so an onboarding probe reads one stable contract.
type sessionFactsAnswer struct {
	Session sessionFactsWire `json:"session"`
}

type sessionFactsWire struct {
	ID                  string     `json:"id"`
	Kind                string     `json:"kind"`
	OwnerID             string     `json:"owner_id"`
	Status              string     `json:"status"`
	EndpointOnline      bool       `json:"endpoint_online"`
	LeaseExpiresAt      *time.Time `json:"lease_expires_at"`
	RegisteredAt        time.Time  `json:"registered_at"`
	LastHeartbeatAt     *time.Time `json:"last_heartbeat_at,omitempty"`
	ActiveSubscriptions int        `json:"active_subscriptions"`
}

func parseSendJSONObjectParam(name string, raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if bytes.HasPrefix(trimmed, []byte(`"`)) {
		var strVal string
		if err := json.Unmarshal(trimmed, &strVal); err != nil {
			return nil, fmt.Errorf("%s must be a JSON object or JSON string: %w", name, err)
		}
		strVal = strings.TrimSpace(strVal)
		if strVal == "" {
			return nil, nil
		}
		trimmed = []byte(strVal)
	}
	if !bytes.HasPrefix(trimmed, []byte("{")) || !bytes.HasSuffix(trimmed, []byte("}")) {
		return nil, fmt.Errorf("%s must be a JSON object", name)
	}
	var obj map[string]any
	if err := json.Unmarshal(trimmed, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%s must be a JSON object", name)
	}
	return json.RawMessage(trimmed), nil
}
