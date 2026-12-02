package main

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

const (
	cardSpecElementBudget   = 190
	cardSpecMaxPayloadBytes = 24000
	cardSpecMaxTimeline     = 20
	cardSpecMaxTags         = 3
)

type stringOrStrings []string

func (s *stringOrStrings) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*s = nil
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte(`"`)) {
		var single string
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return err
		}
		if strings.TrimSpace(single) == "" {
			*s = nil
			return nil
		}
		*s = []string{single}
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("[")) {
		var list []string
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return fmt.Errorf("expected string or array of strings: %w", err)
		}
		*s = list
		return nil
	}
	return fmt.Errorf("expected string or array of strings")
}

type cardSpec struct {
	Kind          string            `json:"kind,omitempty"`
	Title         string            `json:"title,omitempty"`
	Subtitle      string            `json:"subtitle,omitempty"`
	Template      string            `json:"template,omitempty"`
	Status        string            `json:"status,omitempty"`
	Tags          []cardSpecTag     `json:"tags,omitempty"`
	Revision      string            `json:"revision,omitempty"`
	Resolved      string            `json:"resolved,omitempty"`
	Summary       string            `json:"summary,omitempty"`
	Body          stringOrStrings   `json:"body,omitempty"`
	Facts         []cardSpecFact    `json:"facts,omitempty"`
	Events        []cardSpecEvent   `json:"events,omitempty"`
	Handoffs      []cardSpecHandoff `json:"handoffs,omitempty"`
	Details       []cardSpecDetail  `json:"details,omitempty"`
	Tasks         []cardSpecTask    `json:"tasks,omitempty"`
	Footer        string            `json:"footer,omitempty"`
	CardID        string            `json:"card_id,omitempty"`
	Nonce         string            `json:"nonce,omitempty"`
	Since         string            `json:"since,omitempty"`
	Until         string            `json:"until,omitempty"`
	Timeline      *bool             `json:"timeline,omitempty"`
	Expanded      *bool             `json:"expanded,omitempty"`
	TasksExpanded *bool             `json:"tasks_expanded,omitempty"`
}

type cardSpecTag struct {
	Text  string `json:"text"`
	Color string `json:"color,omitempty"`
}

type cardSpecFact struct {
	Label  string `json:"label"`
	Value  string `json:"value,omitempty"`
	State  string `json:"state,omitempty"`
	Detail string `json:"detail,omitempty"`
}

type cardSpecEvent struct {
	At    string `json:"at"`
	Issue string `json:"issue,omitempty"`
	ID    string `json:"id,omitempty"`
	Title string `json:"title,omitempty"`
	Type  string `json:"type"`
	Text  string `json:"text,omitempty"`
}

type cardSpecHandoff struct {
	Type      string                  `json:"type"`
	Issue     string                  `json:"issue,omitempty"`
	ID        string                  `json:"id,omitempty"`
	Title     string                  `json:"title"`
	Task      string                  `json:"task,omitempty"`
	Key       string                  `json:"key,omitempty"`
	Waiting   string                  `json:"waiting,omitempty"`
	Snoozed   string                  `json:"snoozed,omitempty"`
	Resolved  string                  `json:"resolved,omitempty"`
	IfIgnored string                  `json:"if_ignored,omitempty"`
	Detail    []string                `json:"detail,omitempty"`
	Link      *cardSpecLink           `json:"link,omitempty"`
	Question  string                  `json:"question,omitempty"`
	Options   []cardSpecHandoffOption `json:"options,omitempty"`
	Request   string                  `json:"request,omitempty"`
	Steps     []string                `json:"steps,omitempty"`
	Reason    string                  `json:"reason,omitempty"`
	Relaunch  *bool                   `json:"relaunch,omitempty"`
}

type cardSpecHandoffOption struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	Effect      string `json:"effect"`
	Recommended bool   `json:"recommended,omitempty"`
}

type cardSpecLink struct {
	Label  string `json:"label,omitempty"`
	URL    string `json:"url,omitempty"`
	AppURL string `json:"app_url,omitempty"`
}

type cardSpecDetail struct {
	Title    string          `json:"title"`
	Content  stringOrStrings `json:"content"`
	Expanded *bool           `json:"expanded,omitempty"`
}

type cardSpecTask struct {
	ID       string `json:"id,omitempty"`
	Issue    string `json:"issue,omitempty"`
	Title    string `json:"title,omitempty"`
	State    string `json:"state,omitempty"`
	Progress string `json:"progress,omitempty"`
	Note     string `json:"note,omitempty"`
	Env      string `json:"env,omitempty"`
	Harness  string `json:"harness,omitempty"`
	Model    string `json:"model,omitempty"`
}

type cardStyle struct {
	emoji string
	verb  string
	color string
}

var cardSpecEventStyles = map[string]cardStyle{
	"start":    {emoji: "🚀", verb: "新任务", color: "wathet"},
	"done":     {emoji: "✅", verb: "完成", color: "green"},
	"error":    {emoji: "⛔", verb: "报错", color: "red"},
	"blocked":  {emoji: "🚧", verb: "阻塞", color: "orange"},
	"decision": {emoji: "🙋", verb: "待你决策", color: "orange"},
	"action":   {emoji: "🛠", verb: "待你操作", color: "carmine"},
}

var cardSpecHandoffBG = map[string]string{
	"decision": "orange-50",
	"action":   "red-50",
	"error":    "red-50",
}

type factStyle struct {
	order int
	icon  string
	color string
}

var cardSpecFactStyles = map[string]factStyle{
	"fail":    {order: 0, icon: "✕", color: "red"},
	"warn":    {order: 1, icon: "⚠", color: "orange"},
	"running": {order: 2, icon: "●", color: "blue"},
	"pass":    {order: 3, icon: "✓", color: "green"},
	"info":    {order: 4, icon: "·", color: "grey"},
}

type taskStateStyle struct {
	order int
	label string
	color string
}

var cardSpecTaskStyles = map[string]taskStateStyle{
	"waiting": {order: 0, label: "待接手", color: "orange"},
	"blocked": {order: 1, label: "阻塞", color: "red"},
	"running": {order: 2, label: "进行中", color: "blue"},
	"queued":  {order: 3, label: "排队", color: "wathet"},
	"paused":  {order: 4, label: "已暂停", color: "neutral"},
	"backlog": {order: 5, label: "待办", color: "grey"},
	"done":    {order: 6, label: "已完成", color: "green"},
}

var cardSpecTaskSummaryOrder = []string{
	"running", "waiting", "blocked", "queued", "paused", "backlog", "done",
}

var validHeaderTemplates = map[string]bool{
	"blue": true, "wathet": true, "turquoise": true, "green": true,
	"yellow": true, "orange": true, "red": true, "carmine": true,
	"violet": true, "purple": true, "indigo": true, "grey": true, "default": true,
}

func compileCardSpecJSON(raw string, now time.Time) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "null" {
		return "", fmt.Errorf("card_spec must be a non-empty JSON object")
	}
	var spec cardSpec
	if err := json.Unmarshal([]byte(trimmed), &spec); err != nil {
		return "", fmt.Errorf("invalid card_spec JSON: %w", err)
	}
	card, err := compileCardSpec(spec, now)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(card)
	if err != nil {
		return "", fmt.Errorf("marshal compiled card: %w", err)
	}
	return string(encoded), nil
}

func compileCardSpec(spec cardSpec, now time.Time) (map[string]any, error) {
	if now.IsZero() {
		now = time.Now()
	}

	kind := strings.TrimSpace(spec.Kind)
	switch kind {
	case "":
		switch {
		case len(spec.Events) > 0:
			kind = "report"
		case len(spec.Tasks) > 0 &&
			strings.TrimSpace(spec.Summary) == "" &&
			!hasNonEmptyStrings(spec.Body) &&
			len(spec.Facts) == 0 &&
			len(spec.Handoffs) == 0 &&
			len(spec.Details) == 0:
			kind = "overview"
		default:
			kind = "message"
		}
	case "report", "overview", "message":
	default:
		return nil, fmt.Errorf("card_spec: unknown kind %q; expected report, overview, or message", kind)
	}

	explicitTemplate := strings.TrimSpace(spec.Template)
	if explicitTemplate != "" && !validHeaderTemplates[explicitTemplate] {
		return nil, fmt.Errorf("card_spec: unknown template %q", explicitTemplate)
	}

	status := strings.ToLower(strings.TrimSpace(spec.Status))
	switch status {
	case "", "done", "active", "blocked", "error":
	default:
		return nil, fmt.Errorf("card_spec: unknown status %q; expected done, active, blocked, or error", spec.Status)
	}

	if len(spec.Tags) > cardSpecMaxTags {
		return nil, fmt.Errorf("card_spec: header tags support at most %d items, got %d", cardSpecMaxTags, len(spec.Tags))
	}
	var headerTags []any
	for i, tag := range spec.Tags {
		text := strings.TrimSpace(tag.Text)
		if text == "" {
			return nil, fmt.Errorf("card_spec: tags[%d] requires non-empty 'text'", i)
		}
		color := strings.TrimSpace(tag.Color)
		if color == "" {
			color = "neutral"
		}
		headerTags = append(headerTags, map[string]any{
			"tag":   "text_tag",
			"text":  map[string]any{"tag": "plain_text", "content": text},
			"color": color,
		})
	}

	var since *time.Time
	if strings.TrimSpace(spec.Since) != "" {
		parsed, err := parseCardSpecTime(spec.Since, "since")
		if err != nil {
			return nil, err
		}
		since = &parsed
	}
	until := now
	hasExplicitUntil := strings.TrimSpace(spec.Until) != ""
	if hasExplicitUntil {
		parsed, err := parseCardSpecTime(spec.Until, "until")
		if err != nil {
			return nil, err
		}
		until = parsed
	}

	cardID := strings.TrimSpace(spec.CardID)
	nonce := strings.TrimSpace(spec.Nonce)
	if len(spec.Handoffs) > 0 {
		if cardID == "" {
			cardID = newCardSpecID()
		}
		if nonce == "" {
			nonce = newCardSpecNonce()
		}
	}

	resolved := strings.TrimSpace(spec.Resolved)
	elements := make([]any, 0, 8)

	// 1. Optional quiet revision notation line at top.
	if rev := strings.TrimSpace(spec.Revision); rev != "" {
		revText := rev
		if !strings.HasPrefix(revText, "更新于") {
			revText = "更新于 " + revText
		}
		elements = append(elements, cardMD(cardGrey(revText), "", "notation"))
	}

	// 2. Resolved banner.
	hasContentSection := false
	if resolved != "" {
		elements = append(elements, cardBox([]any{cardMD("☑️ "+resolved, "", "")}, "grey"))
		hasContentSection = true
	}

	// 3. Answer-first summary + body.
	if summary := strings.TrimSpace(spec.Summary); summary != "" {
		elements = append(elements, cardMD(summary, "", ""))
		hasContentSection = true
	}
	for _, line := range spec.Body {
		if strings.TrimSpace(line) == "" {
			continue
		}
		elements = append(elements, cardMD(line, "", ""))
		hasContentSection = true
	}

	// 4. Host-rendered facts[] status strip (deterministically sorted fail -> warn -> running -> pass -> info).
	hasFailFact := false
	hasWarnFact := false
	if len(spec.Facts) > 0 {
		factElems, failFact, warnFact, err := renderCardSpecFacts(spec.Facts)
		if err != nil {
			return nil, err
		}
		hasFailFact = failFact
		hasWarnFact = warnFact
		elements = append(elements, factElems...)
		hasContentSection = true
	}

	// 5. Timeline events[].
	wantTimeline := (kind == "report" && (spec.Timeline == nil || *spec.Timeline)) ||
		(kind != "report" && len(spec.Events) > 0 && (spec.Timeline == nil || *spec.Timeline))
	if wantTimeline {
		if hasContentSection {
			elements = append(elements, cardHR())
		}
		timelineElems, err := renderCardSpecTimeline(spec.Events, since, until, hasExplicitUntil)
		if err != nil {
			return nil, err
		}
		elements = append(elements, timelineElems...)
		hasContentSection = true
	}

	// 6. Handoffs (tasks needing user takeover/decision/action/error).
	allHandoffsResolved := len(spec.Handoffs) > 0
	hasUnresolvedError := false
	hasUnresolvedDecisionOrAction := false
	unresolvedRefs := make([]string, 0, len(spec.Handoffs))
	allHandoffRefs := make([]string, 0, len(spec.Handoffs))
	if len(spec.Handoffs) > 0 {
		if len(elements) > 0 {
			elements = append(elements, cardHR())
		}
		elements = append(elements, cardMD(fmt.Sprintf("**需要你处理 · %d**", len(spec.Handoffs)), "", ""))
		base := cardBaseAction{v: 1, card: cardID, nonce: nonce}
		for i, h := range spec.Handoffs {
			boxEl, ref, err := renderCardSpecHandoff(i, h, base, resolved != "")
			if err != nil {
				return nil, err
			}
			elements = append(elements, boxEl)
			if ref != "" {
				allHandoffRefs = appendUnique(allHandoffRefs, ref)
			}
			if strings.TrimSpace(h.Resolved) == "" {
				allHandoffsResolved = false
				if ref != "" {
					unresolvedRefs = appendUnique(unresolvedRefs, ref)
				}
				switch strings.TrimSpace(h.Type) {
				case "error":
					hasUnresolvedError = true
				case "decision", "action":
					hasUnresolvedDecisionOrAction = true
				}
			}
		}
		hasContentSection = true
	}

	// 7. Progressive disclosure details[] (collapsed by default).
	if len(spec.Details) > 0 {
		if hasContentSection {
			elements = append(elements, cardHR())
		}
		detailElems, err := renderCardSpecDetails(spec.Details)
		if err != nil {
			return nil, err
		}
		elements = append(elements, detailElems...)
		hasContentSection = true
	}

	// 8. Task list tasks[] (strictly 1 line per task, collapsed by default on ALL kinds).
	if len(spec.Tasks) > 0 {
		if len(elements) > 0 {
			elements = append(elements, cardHR())
		}
		tasksExpanded := false
		if spec.TasksExpanded != nil {
			tasksExpanded = *spec.TasksExpanded
		} else if spec.Expanded != nil {
			tasksExpanded = *spec.Expanded
		}
		taskElems, err := renderCardSpecTasks(spec.Tasks, tasksExpanded)
		if err != nil {
			return nil, err
		}
		elements = append(elements, taskElems...)
		hasContentSection = true
	} else if kind == "overview" {
		return nil, fmt.Errorf("card_spec: overview card requires 'tasks'")
	}

	if !hasContentSection {
		return nil, fmt.Errorf("card_spec: at least one body section is required (summary, body, facts, events, handoffs, details, tasks, or resolved)")
	}

	// 9. Optional footer notation.
	if footer := strings.TrimSpace(spec.Footer); footer != "" {
		elements = append(elements, cardMD(cardGrey(footer), "", "notation"))
	}

	// Header polarity derivation.
	headerTemplate := deriveHeaderTemplate(
		resolved != "",
		len(spec.Handoffs) > 0 && allHandoffsResolved,
		explicitTemplate,
		hasUnresolvedError,
		hasFailFact,
		hasUnresolvedDecisionOrAction,
		hasWarnFact,
		status,
		kind,
	)

	headerTitle := strings.TrimSpace(spec.Title)
	if headerTitle == "" {
		headerTitle = deriveHeaderTitle(
			kind,
			resolved != "",
			len(spec.Handoffs),
			allHandoffsResolved,
			allHandoffRefs,
			unresolvedRefs,
		)
	}
	headerTitle = truncateRunes(headerTitle, 80)

	headerSubtitle := strings.TrimSpace(spec.Subtitle)
	if headerSubtitle == "" {
		if since != nil {
			headerSubtitle = fmt.Sprintf("%s → %s", cardHHMM(*since, until), until.Format("15:04"))
		} else {
			headerSubtitle = until.Format("01-02 15:04")
		}
	}

	header := map[string]any{
		"title":    map[string]any{"tag": "plain_text", "content": headerTitle},
		"subtitle": map[string]any{"tag": "plain_text", "content": headerSubtitle},
		"template": headerTemplate,
	}
	if len(headerTags) > 0 {
		header["text_tag_list"] = headerTags
	}

	// Schema 2.0 card with NO config.update_multi.
	card := map[string]any{
		"schema": "2.0",
		"header": header,
		"body": map[string]any{
			"direction":        "vertical",
			"vertical_spacing": "10px",
			"elements":         elements,
		},
	}

	totalElements := 0
	for _, el := range elements {
		if obj, ok := el.(map[string]any); ok {
			totalElements += countCardElements(obj)
		}
	}
	if totalElements > cardSpecElementBudget {
		return nil, fmt.Errorf("card_spec: card has %d components, over the %d budget; split it", totalElements, cardSpecElementBudget)
	}

	size, err := cardEnvelopeBytes(card)
	if err != nil {
		return nil, fmt.Errorf("card_spec: measure card payload: %w", err)
	}
	if size > cardSpecMaxPayloadBytes {
		return nil, fmt.Errorf("card_spec: card request is %d bytes, over the %d budget; split it", size, cardSpecMaxPayloadBytes)
	}

	return card, nil
}

func deriveHeaderTemplate(
	hasResolvedBanner bool,
	allHandoffsResolved bool,
	explicitTemplate string,
	hasUnresolvedError bool,
	hasFailFact bool,
	hasUnresolvedDecisionOrAction bool,
	hasWarnFact bool,
	status string,
	kind string,
) string {
	switch {
	case hasResolvedBanner || allHandoffsResolved:
		return "grey"
	case explicitTemplate != "":
		return explicitTemplate
	case hasUnresolvedError || hasFailFact || status == "error":
		return "red"
	case hasUnresolvedDecisionOrAction || hasWarnFact || status == "blocked":
		return "orange"
	case status == "done":
		return "green"
	case kind == "overview":
		return "indigo"
	default:
		return "blue"
	}
}

func deriveHeaderTitle(
	kind string,
	hasResolvedBanner bool,
	handoffCount int,
	allHandoffsResolved bool,
	allRefs []string,
	unresolvedRefs []string,
) string {
	if handoffCount > 0 && allHandoffsResolved {
		if len(allRefs) > 0 {
			limit := min(2, len(allRefs))
			return "☑️ 已处理 · " + strings.Join(allRefs[:limit], "、")
		}
		return "☑️ 已处理"
	}
	if handoffCount > 0 {
		refs := unresolvedRefs
		if len(refs) == 0 {
			refs = allRefs
		}
		if len(refs) > 0 {
			limit := min(2, len(refs))
			suffix := ""
			if len(refs) > 2 {
				suffix = fmt.Sprintf(" 等 %d 项", len(refs))
			}
			return "🙋 需要你 · " + strings.Join(refs[:limit], "、") + suffix
		}
		return "🙋 需要你"
	}
	if hasResolvedBanner {
		return "☑️ 已处理"
	}
	switch kind {
	case "overview":
		return "📊 任务总览"
	case "report":
		return "📋 任务动态"
	default:
		return "📋 通知"
	}
}

func renderCardSpecFacts(facts []cardSpecFact) ([]any, bool, bool, error) {
	type indexedFact struct {
		fact  cardSpecFact
		style factStyle
		state string
	}
	items := make([]indexedFact, 0, len(facts))
	hasFail := false
	hasWarn := false
	for i, f := range facts {
		label := singleLine(f.Label)
		if label == "" {
			return nil, false, false, fmt.Errorf("card_spec: facts[%d] requires 'label'", i)
		}
		state := strings.TrimSpace(f.State)
		if state == "" {
			state = "info"
		}
		st, ok := cardSpecFactStyles[state]
		if !ok {
			return nil, false, false, fmt.Errorf("card_spec: facts[%d] has unknown state %q; expected fail, warn, running, pass, or info", i, state)
		}
		if state == "fail" {
			hasFail = true
		}
		if state == "warn" {
			hasWarn = true
		}
		f.Label = label
		f.Value = singleLine(f.Value)
		f.Detail = strings.TrimSpace(f.Detail)
		items = append(items, indexedFact{fact: f, style: st, state: state})
	}

	sort.SliceStable(items, func(i, j int) bool {
		return items[i].style.order < items[j].style.order
	})

	chips := make([]string, 0, len(items))
	detailElems := make([]any, 0)
	for _, item := range items {
		chip := fmt.Sprintf("<font color='%s'>%s %s</font>", item.style.color, item.style.icon, item.fact.Label)
		if item.fact.Value != "" {
			chip += " " + item.fact.Value
		}
		chips = append(chips, chip)

		if item.fact.Detail != "" {
			head := fmt.Sprintf("<font color='%s'>%s **%s**</font>", item.style.color, item.style.icon, item.fact.Label)
			if item.fact.Value != "" {
				head += "  " + cardGrey(item.fact.Value)
			}
			detailElems = append(detailElems, cardMD(head+"\n"+item.fact.Detail, "", ""))
		}
	}

	out := []any{cardMD(strings.Join(chips, "  ·  "), "", "")}
	if len(detailElems) > 0 {
		out = append(out, cardCollapsiblePanel(
			fmt.Sprintf("**状态详情** · %d 项", len(detailElems)),
			false,
			detailElems,
			"8px",
		))
	}
	return out, hasFail, hasWarn, nil
}

func renderCardSpecTimeline(events []cardSpecEvent, since *time.Time, until time.Time, enforceUntil bool) ([]any, error) {
	type timedEvent struct {
		at    time.Time
		event cardSpecEvent
	}
	picked := make([]timedEvent, 0, len(events))
	for i, ev := range events {
		evType := strings.TrimSpace(ev.Type)
		if evType != "start" && evType != "done" && evType != "error" && evType != "blocked" {
			return nil, fmt.Errorf("card_spec: events[%d] has unknown event type %q; expected one of start, done, error, blocked", i, evType)
		}
		at, err := parseCardSpecTime(ev.At, fmt.Sprintf("events[%d] (%s)", i, evType))
		if err != nil {
			return nil, err
		}
		if firstNonEmpty(ev.Issue, ev.ID, ev.Title, ev.Text) == "" {
			return nil, fmt.Errorf("card_spec: events[%d] (%s) requires at least one of 'issue', 'id', 'title', or 'text'", i, evType)
		}
		if since != nil && !at.After(*since) {
			continue
		}
		if enforceUntil && at.After(until) {
			continue
		}
		picked = append(picked, timedEvent{at: at, event: ev})
	}
	sort.SliceStable(picked, func(i, j int) bool {
		return picked[i].at.Before(picked[j].at)
	})

	elements := []any{cardMD("**任务动态**", "", "")}
	if len(picked) == 0 {
		elements = append(elements, cardMD(cardGrey("上次上报后没有新动态"), "", ""))
		return elements, nil
	}

	hidden := 0
	if len(picked) > cardSpecMaxTimeline {
		hidden = len(picked) - cardSpecMaxTimeline
		picked = picked[hidden:]
	}
	for _, item := range picked {
		style := cardSpecEventStyles[strings.TrimSpace(item.event.Type)]
		ref := firstNonEmpty(item.event.Issue, item.event.ID)
		firstLine := fmt.Sprintf("<font color='%s'>%s %s</font>", style.color, style.emoji, style.verb)
		if ref != "" {
			firstLine += fmt.Sprintf("  **%s**", ref)
		}
		lines := []string{firstLine}
		title := strings.TrimSpace(item.event.Title)
		if title != "" {
			lines = append(lines, title)
		}
		if text := strings.TrimSpace(item.event.Text); text != "" && text != title {
			lines = append(lines, cardGrey(text))
		}
		elements = append(elements, map[string]any{
			"tag":                "column_set",
			"flex_mode":          "none",
			"horizontal_spacing": "10px",
			"columns": []any{
				map[string]any{
					"tag":            "column",
					"width":          "auto",
					"vertical_align": "top",
					"elements":       []any{cardMD(cardGrey(cardHHMM(item.at, until)), "", "notation")},
				},
				map[string]any{
					"tag":            "column",
					"width":          "weighted",
					"weight":         1,
					"vertical_align": "top",
					"elements":       []any{cardMD(strings.Join(lines, "\n"), "", "")},
				},
			},
		})
	}
	if hidden > 0 {
		elements = append(elements, cardMD(cardGrey(fmt.Sprintf("更早的 %d 条已省略", hidden)), "", ""))
	}
	return elements, nil
}

type cardBaseAction struct {
	v     int
	card  string
	nonce string
}

func renderCardSpecHandoff(index int, h cardSpecHandoff, base cardBaseAction, cardResolved bool) (map[string]any, string, error) {
	hType := strings.TrimSpace(h.Type)
	if hType != "decision" && hType != "action" && hType != "error" {
		return nil, "", fmt.Errorf("card_spec: handoffs[%d] type must be decision, action, or error, got %q", index, hType)
	}
	ref := firstNonEmpty(h.Issue, h.ID, h.Task)
	if ref == "" {
		return nil, "", fmt.Errorf("card_spec: handoffs[%d] (%s) requires 'issue', 'id', or 'task'", index, hType)
	}
	where := fmt.Sprintf("handoffs[%d] (%s %s)", index, hType, ref)
	title := strings.TrimSpace(h.Title)
	if title == "" {
		return nil, "", fmt.Errorf("card_spec: %s requires 'title'", where)
	}
	task := firstNonEmpty(h.Task, h.Issue, h.ID)
	key := strings.TrimSpace(h.Key)
	if hType == "decision" && key == "" {
		key = task
	}

	style := cardSpecEventStyles[hType]
	done := strings.TrimSpace(h.Resolved)
	disabled := cardResolved || done != ""

	makeValue := func(op string, extra map[string]any) map[string]any {
		val := map[string]any{
			"v":     base.v,
			"card":  base.card,
			"nonce": base.nonce,
			"task":  task,
			"op":    op,
		}
		if key != "" {
			val["key"] = key
		}
		for k, v := range extra {
			val[k] = v
		}
		return val
	}

	meta := fmt.Sprintf("%s %s", style.emoji, style.verb)
	if waiting := strings.TrimSpace(h.Waiting); waiting != "" {
		meta += " · 已等 " + waiting
	}

	children := []any{
		cardMD(fmt.Sprintf("**%s  %s**\n<font color='%s'>%s</font>", ref, title, style.color, meta), "", ""),
	}
	if done != "" {
		children = append(children, cardMD(fmt.Sprintf("☑️ **%s**", done), "", ""))
	} else if snoozed := strings.TrimSpace(h.Snoozed); snoozed != "" {
		children = append(children, cardMD(cardGrey(fmt.Sprintf("⏰ 已推迟，%s 再提醒", snoozed)), "", "notation"))
	}

	for _, line := range h.Detail {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			children = append(children, cardMD(cardGrey(trimmed), "", "notation"))
		}
	}

	primary := make([]any, 0)
	switch hType {
	case "decision":
		question := strings.TrimSpace(h.Question)
		if question == "" {
			return nil, "", fmt.Errorf("card_spec: %s requires 'question'", where)
		}
		if len(h.Options) < 2 {
			return nil, "", fmt.Errorf("card_spec: %s needs at least two options", where)
		}
		children = append(children, cardMD(question, "", ""))
		anyRecommended := false
		for _, opt := range h.Options {
			if opt.Recommended {
				anyRecommended = true
				break
			}
		}
		for oi, opt := range h.Options {
			optID := strings.TrimSpace(opt.ID)
			optLabel := strings.TrimSpace(opt.Label)
			optEffect := strings.TrimSpace(opt.Effect)
			if optID == "" {
				return nil, "", fmt.Errorf("card_spec: %s option[%d] requires 'id'", where, oi)
			}
			if optLabel == "" {
				return nil, "", fmt.Errorf("card_spec: %s option[%d] requires 'label'", where, oi)
			}
			if optEffect == "" {
				return nil, "", fmt.Errorf("card_spec: %s option[%d] requires 'effect'", where, oi)
			}
			displayLabel := optLabel
			if opt.Recommended {
				displayLabel += " (推荐)"
			}
			children = append(children, cardMD(fmt.Sprintf("**%s  %s**\n%s", optID, displayLabel, cardGrey(optEffect)), "", ""))
			isPrimary := opt.Recommended || !anyRecommended
			primary = append(primary, cardButton(fmt.Sprintf("%s  %s", optID, displayLabel), cardButtonOptions{
				primary:  isPrimary,
				disabled: disabled,
				value:    makeValue("decision.choose", map[string]any{"key": key, "opt": optID}),
			}))
		}
	case "action":
		request := strings.TrimSpace(h.Request)
		if request == "" {
			return nil, "", fmt.Errorf("card_spec: %s requires 'request'", where)
		}
		children = append(children, cardMD(request, "", ""))
		steps := make([]string, 0, len(h.Steps))
		for _, step := range h.Steps {
			if trimmed := strings.TrimSpace(step); trimmed != "" {
				steps = append(steps, fmt.Sprintf("%d. %s", len(steps)+1, trimmed))
			}
		}
		if len(steps) > 0 {
			children = append(children, cardMD(strings.Join(steps, "\n"), "", ""))
		}
		primary = append(primary, cardButton("我已完成", cardButtonOptions{
			primary:  true,
			disabled: disabled,
			value:    makeValue("handoff.done", nil),
		}))
	case "error":
		reason := strings.TrimSpace(h.Reason)
		if reason == "" {
			return nil, "", fmt.Errorf("card_spec: %s requires 'reason'", where)
		}
		children = append(children, cardMD(reason, "", ""))
		if h.Relaunch == nil || *h.Relaunch {
			primary = append(primary, cardButton("重启 worker", cardButtonOptions{
				primary:  true,
				disabled: disabled,
				value:    makeValue("task.relaunch", nil),
				confirm:  "重启 worker 进程，不丢弃工作区和已提交的改动。",
			}))
		}
	}

	if ifIgnored := strings.TrimSpace(h.IfIgnored); ifIgnored != "" {
		children = append(children, cardMD(cardGrey("不处理："+ifIgnored), "", "notation"))
	}

	secondary := make([]any, 0, 3)
	if hType != "error" {
		secondary = append(secondary, cardButton("稍后提醒", cardButtonOptions{
			disabled: disabled,
			value:    makeValue("card.snooze", nil),
		}))
	}
	secondary = append(secondary, cardButton("刷新", cardButtonOptions{
		disabled: disabled,
		value:    makeValue("status.task", nil),
	}))
	if h.Link != nil {
		url := strings.TrimSpace(h.Link.URL)
		label := strings.TrimSpace(h.Link.Label)
		if url != "" {
			if label == "" {
				label = "查看详情"
			}
			secondary = append(secondary, cardButton(label, cardButtonOptions{
				url:    url,
				appURL: strings.TrimSpace(h.Link.AppURL),
			}))
		}
	}

	if len(primary) > 0 {
		children = append(children, cardButtonRow(primary))
	}
	children = append(children, cardButtonRow(secondary))

	bg := cardSpecHandoffBG[hType]
	if disabled {
		bg = "grey"
	}
	return cardBox(children, bg), ref, nil
}

func renderCardSpecDetails(details []cardSpecDetail) ([]any, error) {
	out := make([]any, 0, len(details))
	for i, d := range details {
		title := singleLine(d.Title)
		if title == "" {
			return nil, fmt.Errorf("card_spec: details[%d] requires 'title'", i)
		}
		bodyElems := make([]any, 0, len(d.Content))
		for _, chunk := range d.Content {
			if strings.TrimSpace(chunk) == "" {
				continue
			}
			bodyElems = append(bodyElems, cardMD(chunk, "", ""))
		}
		if len(bodyElems) == 0 {
			return nil, fmt.Errorf("card_spec: details[%d] (%s) requires non-empty 'content'", i, title)
		}
		expanded := false
		if d.Expanded != nil {
			expanded = *d.Expanded
		}
		out = append(out, cardCollapsiblePanel("**"+title+"**", expanded, bodyElems, "8px"))
	}
	return out, nil
}

func renderCardSpecTasks(tasks []cardSpecTask, expanded bool) ([]any, error) {
	type indexedTask struct {
		task  cardSpecTask
		state string
		style taskStateStyle
	}
	items := make([]indexedTask, 0, len(tasks))
	counts := make(map[string]int, len(cardSpecTaskStyles))
	for i, t := range tasks {
		ref := singleLine(firstNonEmpty(t.Issue, t.ID))
		title := singleLine(t.Title)
		if ref == "" && title == "" {
			return nil, fmt.Errorf("card_spec: tasks[%d] requires at least one of 'issue', 'id', or 'title'", i)
		}
		state := strings.TrimSpace(t.State)
		if state == "" {
			state = "running"
		}
		st, ok := cardSpecTaskStyles[state]
		if !ok {
			return nil, fmt.Errorf("card_spec: tasks[%d] has unknown state %q; expected waiting, blocked, running, queued, paused, backlog, or done", i, state)
		}
		counts[state]++
		items = append(items, indexedTask{task: t, state: state, style: st})
	}

	sort.SliceStable(items, func(i, j int) bool {
		return items[i].style.order < items[j].style.order
	})

	taskElems := make([]any, 0, len(items))
	for _, item := range items {
		t := item.task
		ref := singleLine(firstNonEmpty(t.Issue, t.ID))
		title := singleLine(t.Title)
		metaParts := make([]string, 0, 5)
		for _, part := range []string{t.Progress, t.Note, t.Env, t.Harness, t.Model} {
			if cleaned := singleLine(part); cleaned != "" {
				metaParts = append(metaParts, cleaned)
			}
		}

		var b strings.Builder
		fmt.Fprintf(&b, "• <font color='%s'>%s</font>", item.style.color, item.style.label)
		if ref != "" {
			fmt.Fprintf(&b, "  **%s**", ref)
		}
		if title != "" && title != ref {
			if ref != "" {
				b.WriteString(" ")
			} else {
				b.WriteString("  ")
			}
			b.WriteString(title)
		}
		if len(metaParts) > 0 {
			fmt.Fprintf(&b, "  %s", cardGrey(strings.Join(metaParts, " · ")))
		}
		taskElems = append(taskElems, cardMD(b.String(), "", ""))
	}

	countParts := make([]string, 0, len(cardSpecTaskSummaryOrder))
	for _, state := range cardSpecTaskSummaryOrder {
		if n := counts[state]; n > 0 {
			countParts = append(countParts, fmt.Sprintf("%d %s", n, cardSpecTaskStyles[state].label))
		}
	}
	summary := fmt.Sprintf("**任务列表** · %d 个", len(items))
	if len(countParts) > 0 {
		summary += "（" + strings.Join(countParts, " · ") + "）"
	}

	return []any{cardCollapsiblePanel(summary, expanded, taskElems, "6px")}, nil
}

// ---------------------------------------------------------------- primitives

func cardMD(content, align, size string) map[string]any {
	el := map[string]any{
		"tag":     "markdown",
		"content": content,
	}
	if align != "" {
		el["text_align"] = align
	}
	if size != "" {
		el["text_size"] = size
	}
	return el
}

func cardGrey(text string) string {
	return fmt.Sprintf("<font color='grey'>%s</font>", text)
}

func cardHR() map[string]any {
	return map[string]any{"tag": "hr"}
}

func cardBox(children []any, bg string) map[string]any {
	return map[string]any{
		"tag":              "column_set",
		"flex_mode":        "stretch",
		"background_style": bg,
		"columns": []any{
			map[string]any{
				"tag":              "column",
				"width":            "weighted",
				"weight":           1,
				"padding":          "12px 14px",
				"vertical_spacing": "8px",
				"elements":         children,
			},
		},
	}
}

func cardCollapsiblePanel(titleMarkdown string, expanded bool, elements []any, verticalSpacing string) map[string]any {
	return map[string]any{
		"tag":      "collapsible_panel",
		"expanded": expanded,
		"header": map[string]any{
			"title": map[string]any{
				"tag":     "markdown",
				"content": titleMarkdown,
			},
			"icon": map[string]any{
				"tag":   "standard_icon",
				"token": "down-small-ccm_outlined",
				"size":  "16px 16px",
			},
			"icon_position":       "right",
			"icon_expanded_angle": -180,
		},
		"vertical_spacing": verticalSpacing,
		"elements":         elements,
	}
}

type cardButtonOptions struct {
	value    map[string]any
	url      string
	appURL   string
	primary  bool
	disabled bool
	confirm  string
}

func cardButton(text string, opts cardButtonOptions) map[string]any {
	btnType := "default"
	btnSize := "small"
	if opts.primary {
		btnType = "primary_filled"
		btnSize = "medium"
	}
	btn := map[string]any{
		"tag":  "button",
		"text": map[string]any{"tag": "plain_text", "content": text},
		"type": btnType,
		"size": btnSize,
	}
	if opts.url != "" {
		behavior := map[string]any{"type": "open_url", "default_url": opts.url}
		if opts.appURL != "" {
			behavior["pc_url"] = opts.appURL
			behavior["ios_url"] = opts.appURL
			behavior["android_url"] = opts.appURL
		}
		btn["behaviors"] = []any{behavior}
	} else {
		val := opts.value
		if val == nil {
			val = map[string]any{}
		}
		btn["behaviors"] = []any{map[string]any{"type": "callback", "value": val}}
		if opts.disabled {
			btn["disabled"] = true
		}
	}
	if opts.confirm != "" && !opts.disabled {
		btn["confirm"] = map[string]any{
			"title": map[string]any{"tag": "plain_text", "content": fmt.Sprintf("确认%s？", text)},
			"text":  map[string]any{"tag": "plain_text", "content": opts.confirm},
		}
	}
	return btn
}

func cardButtonRow(buttons []any) map[string]any {
	cols := make([]any, 0, len(buttons))
	for _, b := range buttons {
		cols = append(cols, map[string]any{
			"tag":      "column",
			"width":    "auto",
			"elements": []any{b},
		})
	}
	return map[string]any{
		"tag":                "column_set",
		"flex_mode":          "flow",
		"horizontal_spacing": "8px",
		"columns":            cols,
	}
}

func countCardElements(el map[string]any) int {
	count := 1
	for _, key := range []string{"columns", "elements"} {
		sub, ok := el[key].([]any)
		if !ok {
			continue
		}
		for _, item := range sub {
			if child, ok := item.(map[string]any); ok {
				if tag, ok := child["tag"].(string); ok && tag != "" {
					count += countCardElements(child)
				}
			}
		}
	}
	return count
}

func cardEnvelopeBytes(card map[string]any) (int, error) {
	cardJSON, err := json.Marshal(card)
	if err != nil {
		return 0, err
	}
	envelope := map[string]any{
		"receive_id": strings.Repeat("x", 128),
		"root_id":    strings.Repeat("x", 128),
		"msg_type":   "interactive",
		"content":    string(cardJSON),
		"uuid":       strings.Repeat("0", 36),
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return 0, err
	}
	return len(raw), nil
}

// ---------------------------------------------------------------- helpers

func parseCardSpecTime(raw, where string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, fmt.Errorf("card_spec: %s: invalid ISO time", where)
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
	} {
		if parsed, err := time.Parse(layout, trimmed); err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("card_spec: %s: invalid ISO time %q", where, raw)
}

func cardHHMM(t, ref time.Time) string {
	sameDay := t.Year() == ref.Year() && t.Month() == ref.Month() && t.Day() == ref.Day()
	if sameDay {
		return t.Format("15:04")
	}
	return t.Format("01-02 15:04")
}

func singleLine(s string) string {
	if s == "" {
		return ""
	}
	replaced := strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ").Replace(s)
	return strings.Join(strings.Fields(replaced), " ")
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func hasNonEmptyStrings(values []string) bool {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

func appendUnique(dst []string, val string) []string {
	for _, existing := range dst {
		if existing == val {
			return dst
		}
	}
	return append(dst, val)
}

func newCardSpecID() string {
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return "hc_" + hex.EncodeToString(buf[:])
}

func newCardSpecNonce() string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return base64.RawURLEncoding.EncodeToString(buf[:])
}
