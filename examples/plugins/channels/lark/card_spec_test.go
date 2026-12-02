package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
)

func mustCompileSpec(t *testing.T, raw string) map[string]any {
	t.Helper()
	fixedNow := time.Date(2026, 12, 2, 17, 28, 0, 0, time.UTC)
	out, err := compileCardSpecJSON(raw, fixedNow)
	if err != nil {
		t.Fatalf("compileCardSpecJSON failed: %v\nspec=%s", err, raw)
	}
	var card map[string]any
	if err := json.Unmarshal([]byte(out), &card); err != nil {
		t.Fatalf("compiled card invalid JSON: %v", err)
	}
	if card["schema"] != "2.0" {
		t.Fatalf("expected schema 2.0, got %+v", card["schema"])
	}
	if cfg, exists := card["config"]; exists {
		if cfgMap, ok := cfg.(map[string]any); ok {
			if _, hasUpdateMulti := cfgMap["update_multi"]; hasUpdateMulti {
				t.Fatalf("compiled card must NOT emit config.update_multi: %+v", cfgMap)
			}
		}
	}
	header, _ := card["header"].(map[string]any)
	if _, hasSubtitle := header["subtitle"]; hasSubtitle {
		t.Fatalf("1-line header must NOT emit subtitle: %+v", header)
	}
	if _, hasTags := header["text_tag_list"]; hasTags {
		t.Fatalf("1-line header must NOT emit text_tag_list: %+v", header)
	}
	return card
}

func findPanels(card map[string]any) []map[string]any {
	body := card["body"].(map[string]any)
	elements := body["elements"].([]any)
	var panels []map[string]any
	for _, el := range elements {
		m, ok := el.(map[string]any)
		if ok && m["tag"] == "collapsible_panel" {
			panels = append(panels, m)
		}
	}
	return panels
}

func collectButtons(node any) []map[string]any {
	var out []map[string]any
	switch v := node.(type) {
	case map[string]any:
		if v["tag"] == "button" {
			out = append(out, v)
		}
		for _, k := range []string{"columns", "elements"} {
			if child, ok := v[k]; ok {
				out = append(out, collectButtons(child)...)
			}
		}
		if body, ok := v["body"]; ok {
			out = append(out, collectButtons(body)...)
		}
	case []any:
		for _, item := range v {
			out = append(out, collectButtons(item)...)
		}
	}
	return out
}

func TestCardSpecCanonicalProgressReportLayout(t *testing.T) {
	card := mustCompileSpec(t, `{
		"title": "17:30 研发进度汇报",
		"status": "active",
		"summary": "两个主线稳步推进。",
		"epics": [
			{
				"title": "租户 BYOK",
				"progress": 85,
				"color": "purple",
				"icon": "🔑",
				"summary": "全套验收通过，正在独立代码审查。"
			},
			{
				"title": "Cloudwise BI",
				"progress": "25%",
				"summary": "模板仓 PR #3 已合入，主仓稳步推进。"
			},
			{
				"title": "架构整理",
				"summary": "收尾中，暂无量化进度。"
			}
		],
		"other_tasks": "修复 2 处 CI 缓存失效问题。",
		"body": "补充说明：晚间按计划汇总。",
		"tasks": [
			{"issue": "BYOK", "title": "租户自定义模型与供应商接入", "state": "running", "progress": "85%", "note": "独立 CR 中", "env": "box-c1", "harness": "agy", "model": "pro"},
			{"issue": "FAC-531", "title": "特性分类与 Hover 飞线图谱", "state": "running", "progress": "80% · 45 项 E2E 通过"}
		]
	}`)

	header := card["header"].(map[string]any)
	if header["template"] != "blue" {
		t.Fatalf("expected blue header, got %v", header["template"])
	}
	if header["title"].(map[string]any)["content"] != "17:30 研发进度汇报" {
		t.Fatalf("unexpected title: %+v", header["title"])
	}

	elements := card["body"].(map[string]any)["elements"].([]any)
	if len(elements) != 8 {
		t.Fatalf("expected 8 elements, got %d: %+v", len(elements), elements)
	}
	if got := elements[0].(map[string]any)["content"].(string); got != "两个主线稳步推进。" {
		t.Fatalf("unexpected summary: %q", got)
	}
	if got := elements[1].(map[string]any)["content"].(string); got != "<font color='purple'>🔑 **租户 BYOK · 85%**</font>：全套验收通过，正在独立代码审查。" {
		t.Fatalf("unexpected epic[0]: %q", got)
	}
	if got := elements[2].(map[string]any)["content"].(string); got != "<font color='blue'>📊 **Cloudwise BI · 25%**</font>：模板仓 PR #3 已合入，主仓稳步推进。" {
		t.Fatalf("unexpected epic[1]: %q", got)
	}
	if got := elements[3].(map[string]any)["content"].(string); got != "<font color='indigo'>🚀 **架构整理**</font>：收尾中，暂无量化进度。" {
		t.Fatalf("unexpected epic[2]: %q", got)
	}
	if got := elements[4].(map[string]any)["content"].(string); got != "<font color='grey'>📌 **其他任务**</font>：修复 2 处 CI 缓存失效问题。" {
		t.Fatalf("unexpected other_tasks: %q", got)
	}
	if got := elements[5].(map[string]any)["content"].(string); got != "补充说明：晚间按计划汇总。" {
		t.Fatalf("unexpected body: %q", got)
	}
	if elements[6].(map[string]any)["tag"] != "hr" {
		t.Fatalf("expected hr before tasks panel, got %+v", elements[6])
	}

	rawBytes, _ := json.Marshal(card)
	raw := string(rawBytes)
	if strings.Contains(raw, "阻塞") {
		t.Fatalf("empty blockers must never emit blocker text, got %s", raw)
	}
	for _, banned := range []string{"box-c1", "agy", "pro", "█", "▓", "░"} {
		if strings.Contains(raw, banned) {
			t.Fatalf("card leaked forbidden token %q: %s", banned, raw)
		}
	}

	panels := findPanels(card)
	if len(panels) != 1 || panels[0]["expanded"] != false {
		t.Fatalf("tasks panel must default to collapsed (expanded=false), got %+v", panels)
	}
	taskLine0 := panels[0]["elements"].([]any)[0].(map[string]any)["content"].(string)
	wantLine0 := "• <font color='blue'>进行中</font>  **BYOK** 租户自定义模型与供应商接入  <font color='grey'>85% · 独立 CR 中</font>"
	if taskLine0 != wantLine0 {
		t.Fatalf("task[0] = %q, want %q", taskLine0, wantLine0)
	}
}

func TestCardSpecOtherTasksObjectAndEmptyOmission(t *testing.T) {
	card := mustCompileSpec(t, `{
		"other_tasks": {"title": "零散事项", "icon": "🧹", "color": "wathet", "summary": "清理历史分支"}
	}`)
	elements := card["body"].(map[string]any)["elements"].([]any)
	if len(elements) != 1 {
		t.Fatalf("expected 1 element, got %d", len(elements))
	}
	want := "<font color='wathet'>🧹 **零散事项**</font>：清理历史分支"
	if got := elements[0].(map[string]any)["content"].(string); got != want {
		t.Fatalf("other_tasks object = %q, want %q", got, want)
	}

	emptyOther := mustCompileSpec(t, `{
		"summary": "正常推进",
		"other_tasks": {"title": "其他任务", "summary": "   "}
	}`)
	if len(emptyOther["body"].(map[string]any)["elements"].([]any)) != 1 {
		t.Fatalf("empty other_tasks should be omitted, got %+v", emptyOther["body"])
	}
}

func TestCardSpecBlockersRenderingAndPolarity(t *testing.T) {
	single := mustCompileSpec(t, `{
		"epics": [{"title": "主线", "progress": 50, "summary": "等待测试账号"}],
		"blockers": "缺少测试环境密钥"
	}`)
	if single["header"].(map[string]any)["template"] != "orange" {
		t.Fatalf("non-empty blockers must bump default header to orange, got %v", single["header"].(map[string]any)["template"])
	}
	elems := single["body"].(map[string]any)["elements"].([]any)
	if got := elems[1].(map[string]any)["content"].(string); got != "<font color='red'>🚧 **阻塞**</font>：缺少测试环境密钥" {
		t.Fatalf("single blocker = %q", got)
	}

	multi := mustCompileSpec(t, `{
		"blockers": ["缺少密钥", "上游接口 503"]
	}`)
	mElems := multi["body"].(map[string]any)["elements"].([]any)
	wantMulti := "<font color='red'>🚧 **阻塞**</font>\n• 缺少密钥\n• 上游接口 503"
	if got := mElems[0].(map[string]any)["content"].(string); got != wantMulti {
		t.Fatalf("multi blocker = %q, want %q", got, wantMulti)
	}

	multiStr := mustCompileSpec(t, `{
		"blockers": "缺少密钥\n\n上游接口 503"
	}`)
	msElems := multiStr["body"].(map[string]any)["elements"].([]any)
	if got := msElems[0].(map[string]any)["content"].(string); got != wantMulti {
		t.Fatalf("multiline string blocker = %q, want %q", got, wantMulti)
	}

	none := mustCompileSpec(t, `{
		"summary": "一切正常",
		"blockers": ["", "   "]
	}`)
	if none["header"].(map[string]any)["template"] != "blue" {
		t.Fatalf("empty blockers must keep blue header, got %v", none["header"].(map[string]any)["template"])
	}
	if len(none["body"].(map[string]any)["elements"].([]any)) != 1 {
		t.Fatalf("empty blockers must not add elements, got %+v", none["body"])
	}
}

func TestCardSpecHeaderPolarityAndDedicatedHandoffTitles(t *testing.T) {
	cases := []struct {
		name      string
		spec      string
		wantColor string
		wantTitle string
	}{
		{
			name:      "default progress card -> blue & 📋 进展汇报",
			spec:      `{"epics":[{"title":"A","summary":"进行中"}]}`,
			wantColor: "blue",
			wantTitle: "📋 进展汇报",
		},
		{
			name:      "status done -> green",
			spec:      `{"summary":"全部完成","status":"done"}`,
			wantColor: "green",
			wantTitle: "📋 进展汇报",
		},
		{
			name:      "status blocked -> orange",
			spec:      `{"summary":"等待依赖","status":"blocked"}`,
			wantColor: "orange",
			wantTitle: "📋 进展汇报",
		},
		{
			name:      "status error -> red",
			spec:      `{"summary":"服务异常","status":"error"}`,
			wantColor: "red",
			wantTitle: "📋 进展汇报",
		},
		{
			name:      "unresolved decision handoff -> orange & 🙋 待你决策 · prefix",
			spec:      `{"title":"选择发布策略","handoff":{"type":"decision","issue":"FAC-2","title":"选方案","question":"选哪个?","options":[{"id":"opt_fast","label":"先灰度发布","effect":"快"},{"id":"opt_full","label":"全量上线","effect":"稳"}]}}`,
			wantColor: "orange",
			wantTitle: "🙋 待你决策 · 选择发布策略",
		},
		{
			name:      "unresolved decision default title -> 🙋 待你决策 · ref",
			spec:      `{"handoff":{"type":"decision","issue":"FAC-2","title":"选方案","question":"选哪个?","options":[{"id":"opt_a","label":"先灰度","effect":"快"},{"id":"opt_b","label":"全量","effect":"稳"}]}}`,
			wantColor: "orange",
			wantTitle: "🙋 待你决策 · FAC-2",
		},
		{
			name:      "unresolved action handoff -> orange & 🛠 待你操作 · prefix",
			spec:      `{"title":"轮换令牌","handoff":{"type":"action","issue":"FAC-3","title":"刷新密钥","request":"请在后台刷新"}}`,
			wantColor: "orange",
			wantTitle: "🛠 待你操作 · 轮换令牌",
		},
		{
			name:      "unresolved error handoff -> red & ⛔ 异常待处理 · prefix",
			spec:      `{"handoff":{"type":"error","issue":"FAC-1","title":"构建崩溃","reason":"OOM"}}`,
			wantColor: "red",
			wantTitle: "⛔ 异常待处理 · FAC-1",
		},
		{
			name:      "resolved overrides explicit template and error -> grey & ☑️ 已处理",
			spec:      `{"resolved":"已手动解决","template":"red","status":"error"}`,
			wantColor: "grey",
			wantTitle: "☑️ 已处理",
		},
		{
			name:      "top-level resolved with unresolved handoff -> grey & ☑️ 已处理 · ref",
			spec:      `{"resolved":"已由值班处理","handoff":{"type":"error","issue":"FAC-88","title":"崩溃","reason":"OOM"}}`,
			wantColor: "grey",
			wantTitle: "☑️ 已处理 · FAC-88",
		},
		{
			name:      "handoff resolved replaces stale unresolved title prefix -> ☑️ 已处理 · ...",
			spec:      `{"title":"🙋 待你决策 · 选择方案","handoff":{"type":"action","issue":"FAC-9","title":"确认","request":"ok","resolved":"已完成"}}`,
			wantColor: "grey",
			wantTitle: "☑️ 已处理 · 选择方案",
		},
		{
			name:      "explicit template overrides derived orange on non-resolved card",
			spec:      `{"template":"purple","blockers":"b1"}`,
			wantColor: "purple",
			wantTitle: "📋 进展汇报",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			card := mustCompileSpec(t, tc.spec)
			header := card["header"].(map[string]any)
			if got := header["template"]; got != tc.wantColor {
				t.Fatalf("header.template = %v, want %v", got, tc.wantColor)
			}
			if got := header["title"].(map[string]any)["content"]; got != tc.wantTitle {
				t.Fatalf("header.title = %v, want %v", got, tc.wantTitle)
			}
		})
	}
}

func TestCardSpecTasksSingleLineSortingCountsAndCollapsedByDefault(t *testing.T) {
	card := mustCompileSpec(t, `{
		"tasks": [
			{"id": "T-done", "title": "已完成任务\n第二行换行", "state": "done", "note": "耗时\n2m"},
			{"id": "T-back", "title": "待办任务", "state": "backlog"},
			{"id": "T-pause", "title": "暂停任务", "state": "paused"},
			{"id": "T-queue", "title": "排队任务", "state": "queued"},
			{"issue": "FAC-10", "title": "运行中任务", "state": "running", "progress": "3/5", "env": "prod", "harness": "codex", "model": "o3"},
			{"id": "T-block", "title": "阻塞任务", "state": "blocked", "note": "缺凭据"},
			{"id": "T-wait", "title": "待接手任务", "state": "waiting", "note": "等你确认"}
		]
	}`)

	panels := findPanels(card)
	if len(panels) != 1 {
		t.Fatalf("expected 1 tasks collapsible_panel, got %d", len(panels))
	}
	panel := panels[0]
	if panel["expanded"] != false {
		t.Fatalf("tasks panel must default to collapsed, got expanded=%v", panel["expanded"])
	}

	headerContent := panel["header"].(map[string]any)["title"].(map[string]any)["content"].(string)
	if !strings.HasPrefix(headerContent, "**任务列表** · 7 个（") {
		t.Fatalf("unexpected tasks header summary: %q", headerContent)
	}
	for _, wantCount := range []string{"1 进行中", "1 待接手", "1 阻塞", "1 排队", "1 已暂停", "1 待办", "1 已完成"} {
		if !strings.Contains(headerContent, wantCount) {
			t.Fatalf("expected %q in tasks header summary %q", wantCount, headerContent)
		}
	}

	taskElems := panel["elements"].([]any)
	if len(taskElems) != 7 {
		t.Fatalf("expected 7 task lines, got %d", len(taskElems))
	}
	wantOrder := []string{"T-wait", "T-block", "FAC-10", "T-queue", "T-pause", "T-back", "T-done"}
	for i, rawEl := range taskElems {
		content := rawEl.(map[string]any)["content"].(string)
		if strings.Contains(content, "\n") || strings.Contains(content, "\r") {
			t.Fatalf("task[%d] must be strictly 1 line with zero newlines, got %q", i, content)
		}
		if !strings.Contains(content, wantOrder[i]) {
			t.Fatalf("task[%d] expected ref %q (action-proximity sort), got %q", i, wantOrder[i], content)
		}
		for _, leaked := range []string{"prod", "codex", "o3"} {
			if strings.Contains(content, leaked) {
				t.Fatalf("task[%d] must never render env/harness/model (%q): %q", i, leaked, content)
			}
		}
	}

	expandedCard := mustCompileSpec(t, `{
		"tasks": [{"id": "T-1", "title": "T-1", "state": "running"}],
		"tasks_expanded": true
	}`)
	expPanels := findPanels(expandedCard)
	if expPanels[0]["expanded"] != true {
		t.Fatalf("expected tasks_expanded=true to expand panel")
	}
	expHeader := expPanels[0]["header"].(map[string]any)["title"].(map[string]any)["content"].(string)
	if expHeader != "**任务列表** · 1 个（1 进行中）" {
		t.Fatalf("zero counts must be omitted in tasks summary, got %q", expHeader)
	}
	dedupLine := expPanels[0]["elements"].([]any)[0].(map[string]any)["content"].(string)
	if strings.Contains(dedupLine, "**T-1** T-1") {
		t.Fatalf("task title equal to ref must not duplicate ref: %q", dedupLine)
	}
}

func TestCardSpecFocusedHandoffPureChineseOptionsNoSnoozeRefreshAndSingleResolvedBanner(t *testing.T) {
	// 1. Singular `handoff` with pure Chinese option labels, button_label override, no opt.id rendered, no snooze/refresh.
	card := mustCompileSpec(t, `{
		"card_id": "hc_test1234",
		"nonce": "nonce123",
		"revision": "17:30",
		"handoff": {
			"type": "decision",
			"issue": "FAC-99",
			"title": "选择发布策略",
			"waiting": "12m",
			"detail": "单字符串说明行",
			"question": "是否先灰度 10%？",
			"options": [
				{"id": "opt_canary_10", "label": "先灰度放量", "button_label": "灰度 10%", "effect": "低风险", "recommended": true},
				{"id": "opt_full_rollout", "label": "直接全量发布", "effect": "一步到位"}
			],
			"link": {"label": "查看变更", "url": "https://example.com/pr/1", "app_url": "feishu://open/pr/1"}
		},
		"tasks": [
			{"issue": "FAC-99", "title": "发布准备", "state": "waiting"}
		]
	}`)

	rawBytes, _ := json.Marshal(card)
	raw := string(rawBytes)
	for _, want := range []string{
		"更新于 17:30",
		"单字符串说明行",
		`**先灰度放量**  \u003cfont color='blue'\u003e(推荐)\u003c/font\u003e`,
		`**直接全量发布**`,
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("expected %q in compiled handoff card, got %s", want, raw)
		}
	}
	for _, banned := range []string{"需要你处理", "稍后提醒", "刷新", "card.snooze", "status.task"} {
		if strings.Contains(raw, banned) {
			t.Fatalf("handoff card must NOT contain %q, got %s", banned, raw)
		}
	}

	buttons := collectButtons(card)
	if len(buttons) != 3 {
		t.Fatalf("expected exactly 3 buttons (2 options + 1 open_url), got %d: %+v", len(buttons), buttons)
	}
	var sawRecommended, sawSecondaryOpt, sawOpenURL bool
	for _, btn := range buttons {
		label := btn["text"].(map[string]any)["content"].(string)
		if strings.Contains(label, "opt_canary_10") || strings.Contains(label, "opt_full_rollout") {
			t.Fatalf("opt.id must NEVER appear in button text: %q", label)
		}
		beh := btn["behaviors"].([]any)[0].(map[string]any)
		if beh["type"] == "open_url" {
			sawOpenURL = true
			if beh["default_url"] != "https://example.com/pr/1" || beh["pc_url"] != "feishu://open/pr/1" {
				t.Fatalf("unexpected open_url behavior: %+v", beh)
			}
			continue
		}
		val := beh["value"].(map[string]any)
		if val["op"] != "decision.choose" || val["v"] != float64(1) || val["card"] != "hc_test1234" || val["nonce"] != "nonce123" || val["task"] != "FAC-99" {
			t.Fatalf("unexpected callback value: %+v", val)
		}
		switch val["opt"] {
		case "opt_canary_10":
			sawRecommended = true
			if label != "灰度 10% (推荐)" || btn["type"] != "primary_filled" {
				t.Fatalf("unexpected recommended button: label=%q btn=%+v", label, btn)
			}
		case "opt_full_rollout":
			sawSecondaryOpt = true
			if label != "直接全量发布" || btn["type"] != "default" {
				t.Fatalf("unexpected secondary button: label=%q btn=%+v", label, btn)
			}
		}
	}
	if !sawRecommended || !sawSecondaryOpt || !sawOpenURL {
		t.Fatalf("missing expected handoff buttons: rec=%v sec=%v url=%v", sawRecommended, sawSecondaryOpt, sawOpenURL)
	}

	// 2. Single top resolved banner ONLY (no duplicate ☑️ inside handoff box), disables callbacks, strips confirm, keeps open_url clickable.
	resolvedCard := mustCompileSpec(t, `{
		"resolved": "已由 @user 重启处理",
		"handoffs": [
			{
				"type": "error",
				"issue": "FAC-77",
				"title": "构建进程退出",
				"resolved": "旧的内部文案不应重复渲染",
				"reason": "exit status 137",
				"link": {"label": "查看日志", "url": "https://example.com/logs"}
			}
		]
	}`)
	resolvedBytes, _ := json.Marshal(resolvedCard)
	resolvedRaw := string(resolvedBytes)
	if count := strings.Count(resolvedRaw, "☑️"); count != 2 {
		// Exactly 2 occurrences total: 1 in header.title ("☑️ 已处理 · FAC-77") + 1 in top banner ("☑️ 已由 @user 重启处理").
		t.Fatalf("expected exactly 1 top resolved banner (plus header title), found %d ☑️ in %s", count, resolvedRaw)
	}
	if strings.Contains(resolvedRaw, "旧的内部文案不应重复渲染") {
		t.Fatalf("handoff.resolved must not render a duplicate banner when spec.resolved is set: %s", resolvedRaw)
	}
	for _, btn := range collectButtons(resolvedCard) {
		beh := btn["behaviors"].([]any)[0].(map[string]any)
		if beh["type"] == "open_url" {
			if btn["disabled"] == true {
				t.Fatalf("open_url button must stay clickable when resolved: %+v", btn)
			}
		} else {
			if btn["disabled"] != true {
				t.Fatalf("callback button must be disabled when resolved: %+v", btn)
			}
			if _, hasConfirm := btn["confirm"]; hasConfirm {
				t.Fatalf("disabled button must strip confirm: %+v", btn)
			}
		}
	}

	// 3. Revision already starting with "更新" does not double-prefix "更新于 ".
	revCard := mustCompileSpec(t, `{"revision":"更新: 17:30","summary":"ok"}`)
	revRaw, _ := json.Marshal(revCard)
	if strings.Contains(string(revRaw), "更新于 更新") || !strings.Contains(string(revRaw), "更新: 17:30") {
		t.Fatalf("revision already starting with 更新 must not double prefix, got %s", string(revRaw))
	}
}

func TestCardSpecShapeLintRejections(t *testing.T) {
	cases := []struct {
		name string
		spec string
		want string
	}{
		{"empty body", `{"title":"只有标题"}`, "at least one body section"},
		{"legacy facts only rejected as empty body", `{"facts":[{"label":"CI","state":"pass"}]}`, "at least one body section"},
		{"legacy events only rejected as empty body", `{"events":[{"at":"2026-12-01T14:00:00Z","type":"done","title":"x"}]}`, "at least one body section"},
		{"unknown status ready", `{"summary":"x","status":"ready"}`, "unknown status"},
		{"unknown template", `{"summary":"x","template":"neon"}`, "unknown template"},
		{"handoff + epics rejected", `{"epics":[{"title":"A","summary":"ok"}],"handoff":{"type":"action","issue":"FAC-1","title":"T","request":"R"}}`, "handoff card must focus on the handoff only"},
		{"handoff + other_tasks rejected", `{"other_tasks":"misc","handoff":{"type":"action","issue":"FAC-1","title":"T","request":"R"}}`, "handoff card must focus on the handoff only"},
		{"more than 1 handoff rejected", `{"handoffs":[{"type":"action","issue":"FAC-1","title":"T1","request":"R1"},{"type":"action","issue":"FAC-2","title":"T2","request":"R2"}]}`, "at most 1 handoff"},
		{"both handoff and handoffs rejected", `{"handoff":{"type":"action","issue":"FAC-1","title":"T1","request":"R1"},"handoffs":[{"type":"action","issue":"FAC-2","title":"T2","request":"R2"}]}`, "cannot combine 'handoff' and 'handoffs'"},
		{"epic missing title", `{"epics":[{"summary":"进度"}]}`, "requires 'title'"},
		{"epic missing summary", `{"epics":[{"title":"模块"}]}`, "requires 'summary'"},
		{"epic unknown color", `{"epics":[{"title":"模块","color":"magenta","summary":"ok"}]}`, "unknown color"},
		{"other_tasks unknown color", `{"other_tasks":{"color":"magenta","summary":"ok"}}`, "unknown color"},
		{"decision fewer than 2 options", `{"handoff":{"type":"decision","id":"D-1","title":"T","question":"Q","options":[{"id":"A","label":"方案一","effect":"E"}]}}`, "at least two options"},
		{"action missing request", `{"handoff":{"type":"action","id":"A-1","title":"T"}}`, "requires 'request'"},
		{"error missing reason", `{"handoff":{"type":"error","id":"E-1","title":"T"}}`, "requires 'reason'"},
		{"invalid task state", `{"tasks":[{"id":"T-1","state":"flying"}]}`, "unknown state"},
		{"task missing id issue title", `{"tasks":[{"state":"running"}]}`, "requires at least one of"},
	}
	fixedNow := time.Date(2026, 12, 2, 17, 28, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := compileCardSpecJSON(tc.spec, fixedNow); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%s: expected error containing %q, got %v", tc.name, tc.want, err)
			}
		})
	}

	// Element budget > 190 rejected.
	var manyTasks []map[string]any
	for i := 0; i < 195; i++ {
		manyTasks = append(manyTasks, map[string]any{"id": "T", "title": "x", "state": "running"})
	}
	bigElemSpec, _ := json.Marshal(map[string]any{"tasks": manyTasks})
	if _, err := compileCardSpecJSON(string(bigElemSpec), fixedNow); err == nil || !strings.Contains(err.Error(), "190 budget") {
		t.Fatalf("expected element budget error, got %v", err)
	}

	// Payload > 24000 bytes rejected.
	bigPayloadSpec, _ := json.Marshal(map[string]any{"summary": strings.Repeat("测", 10000)})
	if _, err := compileCardSpecJSON(string(bigPayloadSpec), fixedNow); err == nil || !strings.Contains(err.Error(), "24000 budget") {
		t.Fatalf("expected payload byte budget error, got %v", err)
	}
}

func TestLaneCardCompliesWithSchema2NoUpdateMulti(t *testing.T) {
	raw, err := laneCard(channel.Lane{
		ID:        "lane_1",
		SessionID: "sess_1",
		Channel:   "lark.thread.1",
		ThreadID:  "omt_1",
	}, channel.LaneStateOnline, nil, "测试会话")
	if err != nil {
		t.Fatalf("laneCard failed: %v", err)
	}
	var card map[string]any
	if err := json.Unmarshal([]byte(raw), &card); err != nil {
		t.Fatalf("laneCard invalid JSON: %v", err)
	}
	if card["schema"] != "2.0" {
		t.Fatalf("laneCard must declare schema 2.0, got %+v", card["schema"])
	}
	if cfg, ok := card["config"].(map[string]any); ok {
		if _, has := cfg["update_multi"]; has {
			t.Fatalf("laneCard must NOT emit config.update_multi: %+v", cfg)
		}
	}
}
