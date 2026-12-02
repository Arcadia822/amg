package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func mustCompileSpec(t *testing.T, raw string) map[string]any {
	t.Helper()
	fixedNow := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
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

func TestCardSpecKindInferenceAndNoDroppedFields(t *testing.T) {
	// 1. Only tasks -> inferred overview, indigo header, title 📊 任务总览, collapsed by default!
	overview := mustCompileSpec(t, `{
		"tasks": [
			{"id": "T-1", "title": "构建镜像", "state": "running"}
		]
	}`)
	header := overview["header"].(map[string]any)
	if header["template"] != "indigo" {
		t.Fatalf("expected indigo header for overview, got %v", header["template"])
	}
	if header["title"].(map[string]any)["content"] != "📊 任务总览" {
		t.Fatalf("unexpected overview title: %+v", header["title"])
	}
	panels := findPanels(overview)
	if len(panels) != 1 || panels[0]["expanded"] != false {
		t.Fatalf("overview tasks panel must default to collapsed (expanded=false), got %+v", panels)
	}

	// 2. Events present -> inferred report, blue header, title 📋 任务动态.
	report := mustCompileSpec(t, `{
		"events": [
			{"at": "2026-12-01T14:00:00Z", "issue": "FAC-1", "type": "start", "title": "启动"}
		]
	}`)
	rHeader := report["header"].(map[string]any)
	if rHeader["template"] != "blue" {
		t.Fatalf("expected blue header for report, got %v", rHeader["template"])
	}
	if rHeader["title"].(map[string]any)["content"] != "📋 任务动态" {
		t.Fatalf("unexpected report title: %+v", rHeader["title"])
	}

	// 3. Cross-kind fields (summary + body + facts + events + handoffs + details + tasks + footer) all preserved!
	combined := mustCompileSpec(t, `{
		"kind": "message",
		"title": "综合巡检",
		"revision": "14:30 v2",
		"tags": [{"text": "P1", "color": "red"}, {"text": "CI"}],
		"summary": "发现 1 项待决策与 1 项告警。",
		"body": ["第一段说明", "第二段说明"],
		"facts": [
			{"label": "单测", "value": "12/12", "state": "pass"},
			{"label": "覆盖率", "value": "74%", "state": "warn", "detail": "低于 80% 阈值"}
		],
		"events": [
			{"at": "2026-12-01T14:10:00Z", "id": "EV-1", "type": "done", "text": "部署完成"}
		],
		"handoffs": [{
			"type": "action",
			"id": "ACT-1",
			"title": "刷新密钥",
			"request": "请在控制台轮换令牌",
			"steps": ["打开控制台", "点击轮换"]
		}],
		"details": [{"title": "日志摘录", "content": "line1\nline2"}],
		"tasks": [{"id": "T-1", "title": "清理缓存", "state": "done"}],
		"footer": "由巡检任务自动生成"
	}`)
	rawBytes, _ := json.Marshal(combined)
	raw := string(rawBytes)
	for _, want := range []string{
		"更新于 14:30 v2",
		"发现 1 项待决策与 1 项告警。",
		"第一段说明",
		"第二段说明",
		"状态详情",
		"部署完成",
		"需要你处理 · 1",
		"刷新密钥",
		"日志摘录",
		"任务列表",
		"由巡检任务自动生成",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("expected combined card to retain %q, got %s", want, raw)
		}
	}
	tags := combined["header"].(map[string]any)["text_tag_list"].([]any)
	if len(tags) != 2 {
		t.Fatalf("expected 2 header tags, got %+v", tags)
	}
}

func TestCardSpecHeaderPolarity(t *testing.T) {
	cases := []struct {
		name string
		spec string
		want string
	}{
		{
			name: "resolved overrides everything including explicit template and error",
			spec: `{"resolved":"已手动解决","template":"red","facts":[{"label":"构建","state":"fail"}]}`,
			want: "grey",
		},
		{
			name: "all handoffs resolved -> grey",
			spec: `{"template":"orange","handoffs":[{"type":"action","id":"A-1","title":"确认","request":"ok","resolved":"已完成"}]}`,
			want: "grey",
		},
		{
			name: "explicit template overrides derived red/orange/green",
			spec: `{"template":"purple","facts":[{"label":"构建","state":"fail"}]}`,
			want: "purple",
		},
		{
			name: "unresolved error handoff -> red",
			spec: `{"handoffs":[{"type":"error","id":"E-1","title":"崩溃","reason":"OOM"}]}`,
			want: "red",
		},
		{
			name: "fail fact -> red",
			spec: `{"summary":"失败","facts":[{"label":"单测","state":"fail"},{"label":"构建","state":"warn"}]}`,
			want: "red",
		},
		{
			name: "unresolved decision handoff -> orange",
			spec: `{"handoffs":[{"type":"decision","id":"D-1","title":"选方案","question":"选哪个?","options":[{"id":"A","label":"方案A","effect":"快"},{"id":"B","label":"方案B","effect":"稳"}]}]}`,
			want: "orange",
		},
		{
			name: "warn fact -> orange",
			spec: `{"summary":"告警","facts":[{"label":"延迟","state":"warn"},{"label":"健康","state":"pass"}]}`,
			want: "orange",
		},
		{
			name: "status error -> red",
			spec: `{"summary":"服务异常","status":"error"}`,
			want: "red",
		},
		{
			name: "status blocked -> orange",
			spec: `{"summary":"等待依赖","status":"blocked"}`,
			want: "orange",
		},
		{
			name: "status done -> green",
			spec: `{"summary":"全部完成","status":"done"}`,
			want: "green",
		},
		{
			name: "status active -> blue",
			spec: `{"summary":"运行中","status":"active"}`,
			want: "blue",
		},
		{
			name: "overview -> indigo",
			spec: `{"tasks":[{"id":"T-1","title":"运行中","state":"running"}]}`,
			want: "indigo",
		},
		{
			name: "default message -> blue",
			spec: `{"summary":"普通通知"}`,
			want: "blue",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			card := mustCompileSpec(t, tc.spec)
			got := card["header"].(map[string]any)["template"]
			if got != tc.want {
				t.Fatalf("header.template = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCardSpecFactsDeterministicOrderingAndDetailsPanel(t *testing.T) {
	card := mustCompileSpec(t, `{
		"facts": [
			{"label": "备注", "state": "info", "value": "v1"},
			{"label": "单测", "state": "pass", "value": "10/10"},
			{"label": "编译", "state": "running", "value": "50%"},
			{"label": "覆盖率", "state": "warn", "value": "60%", "detail": "需要补充边界测试"},
			{"label": "构建", "state": "fail", "value": "exit 1", "detail": "syntax error"}
		]
	}`)
	body := card["body"].(map[string]any)
	elements := body["elements"].([]any)
	strip := elements[0].(map[string]any)["content"].(string)

	// Verify deterministic severity order: fail -> warn -> running -> pass -> info.
	order := []string{"构建", "覆盖率", "编译", "单测", "备注"}
	lastPos := -1
	for _, label := range order {
		pos := strings.Index(strip, label)
		if pos <= lastPos {
			t.Fatalf("facts strip not sorted fail->warn->running->pass->info: %q", strip)
		}
		lastPos = pos
	}

	panels := findPanels(card)
	if len(panels) != 1 {
		t.Fatalf("expected 1 collapsed detail panel for facts with detail, got %d", len(panels))
	}
	if panels[0]["expanded"] != false {
		t.Fatalf("facts detail panel must be collapsed by default")
	}
}

func TestCardSpecTasksSingleLineSortingCountsAndCollapsedByDefault(t *testing.T) {
	card := mustCompileSpec(t, `{
		"kind": "overview",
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
		t.Fatalf("tasks panel must default to collapsed even on overview, got expanded=%v", panel["expanded"])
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
	}

	// Verify explicit tasks_expanded: true expands it, zero counts are omitted, and duplicate title==ref is deduplicated.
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

func TestCardSpecHandoffsCallbacksRecommendedAndResolvedLock(t *testing.T) {
	// Active decision with recommended option + open_url link + error handoff with confirm.
	card := mustCompileSpec(t, `{
		"card_id": "hc_test1234",
		"nonce": "nonce123",
		"handoffs": [
			{
				"type": "decision",
				"issue": "FAC-99",
				"title": "选择发布策略",
				"waiting": "12m",
				"question": "是否先灰度 10%？",
				"options": [
					{"id": "A", "label": "先灰度", "effect": "低风险", "recommended": true},
					{"id": "B", "label": "全量发布", "effect": "一步到位"}
				],
				"link": {"label": "查看变更", "url": "https://example.com/pr/1", "app_url": "feishu://open/pr/1"}
			},
			{
				"type": "error",
				"id": "ERR-1",
				"title": "构建进程退出",
				"reason": "exit status 137"
			}
		]
	}`)

	buttons := collectButtons(card)
	var sawRecommended, sawSecondaryOpt, sawSnooze, sawRefresh, sawOpenURL, sawRelaunchConfirm bool
	for _, btn := range buttons {
		label := btn["text"].(map[string]any)["content"].(string)
		behaviors := btn["behaviors"].([]any)
		beh := behaviors[0].(map[string]any)
		if beh["type"] == "open_url" {
			sawOpenURL = true
			if beh["default_url"] != "https://example.com/pr/1" || beh["pc_url"] != "feishu://open/pr/1" {
				t.Fatalf("unexpected open_url behavior: %+v", beh)
			}
			continue
		}
		val := beh["value"].(map[string]any)
		switch val["op"] {
		case "decision.choose":
			if val["v"] != float64(1) || val["card"] != "hc_test1234" || val["nonce"] != "nonce123" || val["task"] != "FAC-99" || val["key"] != "FAC-99" {
				t.Fatalf("unexpected decision callback value: %+v", val)
			}
			if val["opt"] == "A" {
				sawRecommended = true
				if !strings.Contains(label, "(推荐)") || btn["type"] != "primary_filled" {
					t.Fatalf("recommended option must include (推荐) and primary_filled style: %+v", btn)
				}
			} else if val["opt"] == "B" {
				sawSecondaryOpt = true
				if btn["type"] != "default" {
					t.Fatalf("non-recommended option should use default style when another is recommended: %+v", btn)
				}
			}
		case "card.snooze":
			sawSnooze = true
		case "status.task":
			sawRefresh = true
		case "task.relaunch":
			if btn["confirm"] != nil {
				sawRelaunchConfirm = true
			}
		}
	}
	if !sawRecommended || !sawSecondaryOpt || !sawSnooze || !sawRefresh || !sawOpenURL || !sawRelaunchConfirm {
		t.Fatalf("missing expected handoff buttons: rec=%v sec=%v snooze=%v refresh=%v url=%v confirm=%v",
			sawRecommended, sawSecondaryOpt, sawSnooze, sawRefresh, sawOpenURL, sawRelaunchConfirm)
	}

	// Global resolved banner disables all callback buttons, strips confirm, keeps open_url clickable!
	resolvedCard := mustCompileSpec(t, `{
		"resolved": "已由 @user 选择方案 A",
		"handoffs": [
			{
				"type": "error",
				"id": "ERR-1",
				"title": "构建进程退出",
				"reason": "exit status 137",
				"link": {"label": "查看日志", "url": "https://example.com/logs"}
			}
		]
	}`)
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
}

func TestCardSpecTimelineMax20AndFiltering(t *testing.T) {
	var events []map[string]any
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 25; i++ {
		events = append(events, map[string]any{
			"at":    base.Add(time.Duration(i) * time.Minute).Format(time.RFC3339),
			"id":    "EV",
			"type":  "done",
			"title": "item",
		})
	}
	rawSpec, _ := json.Marshal(map[string]any{"events": events})
	card := mustCompileSpec(t, string(rawSpec))
	rawBytes, _ := json.Marshal(card)
	if !strings.Contains(string(rawBytes), "更早的 5 条已省略") {
		t.Fatalf("expected timeline truncation notice for 25 events, got %s", string(rawBytes))
	}

	// Empty events on kind=report renders timeline empty state (parity with cards.ts).
	emptyReport := mustCompileSpec(t, `{"kind":"report","events":[]}`)
	emptyRaw, _ := json.Marshal(emptyReport)
	if !strings.Contains(string(emptyRaw), "上次上报后没有新动态") {
		t.Fatalf("expected empty report timeline notice, got %s", string(emptyRaw))
	}

	// Timeline text renders in grey when distinct from title, and is omitted when equal to title.
	textEv := mustCompileSpec(t, `{
		"events": [
			{"at": "2026-12-01T14:00:00Z", "id": "EV-1", "type": "done", "title": "标题", "text": "补充说明"},
			{"at": "2026-12-01T14:05:00Z", "id": "EV-2", "type": "done", "title": "重复", "text": "重复"}
		]
	}`)
	evBodyElems := textEv["body"].(map[string]any)["elements"].([]any)
	ev1Content := evBodyElems[1].(map[string]any)["columns"].([]any)[1].(map[string]any)["elements"].([]any)[0].(map[string]any)["content"].(string)
	ev2Content := evBodyElems[2].(map[string]any)["columns"].([]any)[1].(map[string]any)["elements"].([]any)[0].(map[string]any)["content"].(string)
	if !strings.Contains(ev1Content, "<font color='grey'>补充说明</font>") {
		t.Fatalf("expected distinct event text in grey, got %q", ev1Content)
	}
	if strings.Contains(ev2Content, "<font color='grey'>重复</font>") {
		t.Fatalf("expected duplicate event text equal to title to be omitted, got %q", ev2Content)
	}
}

func TestCardSpecShapeLintRejections(t *testing.T) {
	cases := []struct {
		name string
		spec string
		want string
	}{
		{"empty body", `{"title":"只有标题"}`, "at least one body section"},
		{"unknown kind", `{"kind":"unknown","summary":"x"}`, "unknown kind"},
		{"unknown status", `{"summary":"x","status":"weird"}`, "unknown status"},
		{"overview without tasks", `{"kind":"overview","summary":"x"}`, "overview card requires 'tasks'"},
		{"event missing issue/id/title/text", `{"events":[{"at":"2026-12-01T14:00:00Z","type":"done"}]}`, "requires at least one of"},
		{"too many tags", `{"summary":"x","tags":[{"text":"1"},{"text":"2"},{"text":"3"},{"text":"4"}]}`, "at most 3"},
		{"decision fewer than 2 options", `{"handoffs":[{"type":"decision","id":"D-1","title":"T","question":"Q","options":[{"id":"A","label":"L","effect":"E"}]}]}`, "at least two options"},
		{"action missing request", `{"handoffs":[{"type":"action","id":"A-1","title":"T"}]}`, "requires 'request'"},
		{"error missing reason", `{"handoffs":[{"type":"error","id":"E-1","title":"T"}]}`, "requires 'reason'"},
		{"invalid task state", `{"tasks":[{"id":"T-1","state":"flying"}]}`, "unknown state"},
		{"task missing id issue title", `{"tasks":[{"state":"running"}]}`, "requires at least one of"},
		{"invalid fact state", `{"facts":[{"label":"CI","state":"broken"}]}`, "unknown state"},
		{"detail missing content", `{"details":[{"title":"日志","content":""}]}`, "non-empty 'content'"},
	}
	fixedNow := time.Date(2026, 12, 1, 14, 30, 0, 0, time.UTC)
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
