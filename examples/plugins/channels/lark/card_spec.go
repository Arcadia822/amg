package main

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	cardSpecElementBudget   = 190
	cardSpecMaxPayloadBytes = 24000
	cardSpecMaxButtonRunes  = 24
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
		var out []string
		for _, line := range strings.Split(single, "\n") {
			if cleaned := strings.TrimSpace(line); cleaned != "" {
				out = append(out, cleaned)
			}
		}
		*s = out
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

// cardSpecProgress accepts a string (kept as-is, e.g. "85%") or a JSON number
// (formatted with a trailing "%", e.g. 85 -> "85%").
type cardSpecProgress string

func (p *cardSpecProgress) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*p = ""
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte(`"`)) {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*p = cardSpecProgress(singleLine(s))
		return nil
	}
	var num float64
	if err := json.Unmarshal(trimmed, &num); err != nil {
		return fmt.Errorf("progress must be a string or number")
	}
	if math.IsNaN(num) || math.IsInf(num, 0) {
		return fmt.Errorf("progress must be a finite number")
	}
	*p = cardSpecProgress(strconv.FormatFloat(num, 'f', -1, 64) + "%")
	return nil
}

// cardSpecOtherTasks accepts either a plain summary string or an object
// {title?, icon?, color?, summary}. Empty summary omits the section.
type cardSpecOtherTasks struct {
	Title   string `json:"title,omitempty"`
	Icon    string `json:"icon,omitempty"`
	Color   string `json:"color,omitempty"`
	Summary string `json:"summary,omitempty"`
}

func (o *cardSpecOtherTasks) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*o = cardSpecOtherTasks{}
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte(`"`)) {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*o = cardSpecOtherTasks{Summary: s}
		return nil
	}
	if bytes.HasPrefix(trimmed, []byte("{")) {
		type alias cardSpecOtherTasks
		var decoded alias
		if err := json.Unmarshal(trimmed, &decoded); err != nil {
			return fmt.Errorf("other_tasks must be a string or object: %w", err)
		}
		*o = cardSpecOtherTasks(decoded)
		return nil
	}
	return fmt.Errorf("other_tasks must be a string or object")
}

type cardSpec struct {
	Title         string              `json:"title,omitempty"`
	Template      string              `json:"template,omitempty"`
	Status        string              `json:"status,omitempty"`
	Revision      string              `json:"revision,omitempty"`
	Resolved      string              `json:"resolved,omitempty"`
	Summary       string              `json:"summary,omitempty"`
	Epics         []cardSpecEpic      `json:"epics,omitempty"`
	OtherTasks    *cardSpecOtherTasks `json:"other_tasks,omitempty"`
	Body          stringOrStrings     `json:"body,omitempty"`
	Blockers      stringOrStrings     `json:"blockers,omitempty"`
	Handoff       *cardSpecHandoff    `json:"handoff,omitempty"`
	Handoffs      []cardSpecHandoff   `json:"handoffs,omitempty"`
	Tasks         []cardSpecTask      `json:"tasks,omitempty"`
	TasksExpanded *bool               `json:"tasks_expanded,omitempty"`
	CardID        string              `json:"card_id,omitempty"`
	Nonce         string              `json:"nonce,omitempty"`
}

type cardSpecEpic struct {
	Title    string           `json:"title"`
	Progress cardSpecProgress `json:"progress,omitempty"`
	Color    string           `json:"color,omitempty"`
	Icon     string           `json:"icon,omitempty"`
	Summary  string           `json:"summary"`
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
	Detail    stringOrStrings         `json:"detail,omitempty"`
	Link      *cardSpecLink           `json:"link,omitempty"`
	Question  string                  `json:"question,omitempty"`
	Options   []cardSpecHandoffOption `json:"options,omitempty"`
	Request   string                  `json:"request,omitempty"`
	Steps     stringOrStrings         `json:"steps,omitempty"`
	Reason    string                  `json:"reason,omitempty"`
	Relaunch  *bool                   `json:"relaunch,omitempty"`
}

type cardSpecHandoffOption struct {
	ID          string `json:"id"`
	Label       string `json:"label"`
	ButtonLabel string `json:"button_label,omitempty"`
	Effect      string `json:"effect"`
	Recommended bool   `json:"recommended,omitempty"`
}

type cardSpecLink struct {
	Label  string `json:"label,omitempty"`
	URL    string `json:"url,omitempty"`
	AppURL string `json:"app_url,omitempty"`
}

type cardSpecTask struct {
	ID       string `json:"id,omitempty"`
	Issue    string `json:"issue,omitempty"`
	Title    string `json:"title,omitempty"`
	State    string `json:"state,omitempty"`
	Progress string `json:"progress,omitempty"`
	Note     string `json:"note,omitempty"`
}

type cardStyle struct {
	emoji string
	verb  string
	color string
}

var cardSpecHandoffStyles = map[string]cardStyle{
	"error":    {emoji: "⛔", verb: "异常待处理", color: "red"},
	"decision": {emoji: "🙋", verb: "待你决策", color: "orange"},
	"action":   {emoji: "🛠", verb: "待你操作", color: "orange"},
}

var cardSpecHandoffBG = map[string]string{
	"decision": "orange-50",
	"action":   "red-50",
	"error":    "red-50",
}

var cardSpecEpicPalette = []string{
	"purple", "blue", "indigo", "turquoise", "wathet", "orange",
}

var cardSpecEpicIcons = []string{
	"🔑", "📊", "🚀", "🧩", "⚙️", "📌",
}

var validFontColors = map[string]bool{
	"red": true, "orange": true, "yellow": true, "green": true,
	"turquoise": true, "wathet": true, "blue": true, "indigo": true,
	"purple": true, "violet": true, "carmine": true, "grey": true, "neutral": true,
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

func compileCardSpec(spec cardSpec, _ time.Time) (map[string]any, error) {
	explicitTemplate := strings.TrimSpace(spec.Template)
	if explicitTemplate != "" && !validHeaderTemplates[explicitTemplate] {
		return nil, fmt.Errorf("card_spec: unknown template %q", explicitTemplate)
	}

	status := strings.ToLower(strings.TrimSpace(spec.Status))
	switch status {
	case "", "active", "done", "blocked", "error":
	default:
		return nil, fmt.Errorf("card_spec: unknown status %q; expected active, done, blocked, or error", spec.Status)
	}

	if spec.Handoff != nil && len(spec.Handoffs) > 0 {
		return nil, fmt.Errorf("card_spec: cannot combine 'handoff' and 'handoffs'; provide only 'handoff'")
	}
	if len(spec.Handoffs) > 1 {
		return nil, fmt.Errorf("card_spec: each card supports at most 1 handoff; send multiple handoffs as separate cards")
	}

	var activeHandoff *cardSpecHandoff
	if spec.Handoff != nil {
		activeHandoff = spec.Handoff
	} else if len(spec.Handoffs) == 1 {
		activeHandoff = &spec.Handoffs[0]
	}

	hasOtherTasks := spec.OtherTasks != nil && strings.TrimSpace(spec.OtherTasks.Summary) != ""
	if activeHandoff != nil && (len(spec.Epics) > 0 || hasOtherTasks) {
		return nil, fmt.Errorf("card_spec: handoff card must focus on the handoff only (omit epics/other_tasks; send progress reports in a separate card)")
	}

	cardID := strings.TrimSpace(spec.CardID)
	nonce := strings.TrimSpace(spec.Nonce)
	if activeHandoff != nil {
		if cardID == "" {
			cardID = newCardSpecID()
		}
		if nonce == "" {
			nonce = newCardSpecNonce()
		}
	}

	handoffResolved := ""
	if activeHandoff != nil {
		handoffResolved = strings.TrimSpace(activeHandoff.Resolved)
	}
	resolvedBanner := firstNonEmpty(spec.Resolved, handoffResolved)
	isResolved := resolvedBanner != ""

	elements := make([]any, 0, 8)

	// 1. Optional quiet revision notation line at top (for mode: "update").
	if revText := singleLine(spec.Revision); revText != "" {
		if !strings.HasPrefix(revText, "更新") {
			revText = "更新于 " + revText
		}
		elements = append(elements, cardMD(cardGrey(revText), "", "notation"))
	}

	// 2. Single top resolved banner (never duplicated inside handoff box).
	hasContentSection := false
	if isResolved {
		elements = append(elements, cardBox([]any{cardMD("☑️ "+resolvedBanner, "", "")}, "grey"))
		hasContentSection = true
	}

	// 3. Optional 1-sentence human-readable intro/conclusion.
	if summary := strings.TrimSpace(spec.Summary); summary != "" {
		elements = append(elements, cardMD(summary, "", ""))
		hasContentSection = true
	}

	// 4. Epic-grouped progress paragraphs (color + icon + optional %, no progress bars).
	if len(spec.Epics) > 0 {
		epicElems, err := renderCardSpecEpics(spec.Epics)
		if err != nil {
			return nil, err
		}
		elements = append(elements, epicElems...)
		hasContentSection = true
	}

	// 5. Optional miscellaneous/stray tasks parallel to epics (no % and no progress bar).
	if spec.OtherTasks != nil {
		otherEl, err := renderCardSpecOtherTasks(*spec.OtherTasks)
		if err != nil {
			return nil, err
		}
		if otherEl != nil {
			elements = append(elements, otherEl)
			hasContentSection = true
		}
	}

	// 6. Optional general/ad-hoc paragraphs.
	for _, line := range spec.Body {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			elements = append(elements, cardMD(trimmed, "", ""))
			hasContentSection = true
		}
	}

	// 7. Blockers — ONLY rendered when non-empty (never emit "阻塞 · 无").
	hasBlockers := false
	if blockerEl := renderCardSpecBlockers(spec.Blockers); blockerEl != nil {
		elements = append(elements, blockerEl)
		hasBlockers = true
		hasContentSection = true
	}

	// 8. Focused handoff (at most 1 per card; header already names its type, so no extra body heading).
	handoffType := ""
	handoffRef := ""
	if activeHandoff != nil {
		base := cardBaseAction{v: 1, card: cardID, nonce: nonce}
		boxEl, hType, ref, err := renderCardSpecHandoff(*activeHandoff, base, isResolved)
		if err != nil {
			return nil, err
		}
		handoffType = hType
		handoffRef = ref
		elements = append(elements, boxEl)
		hasContentSection = true
	}

	// 9. Task list tasks[] (strictly 1 line per task, collapsed by default).
	if len(spec.Tasks) > 0 {
		if len(elements) > 0 {
			elements = append(elements, cardHR())
		}
		tasksExpanded := false
		if spec.TasksExpanded != nil {
			tasksExpanded = *spec.TasksExpanded
		}
		taskElems, err := renderCardSpecTasks(spec.Tasks, tasksExpanded)
		if err != nil {
			return nil, err
		}
		elements = append(elements, taskElems...)
		hasContentSection = true
	}

	if !hasContentSection {
		return nil, fmt.Errorf("card_spec: at least one body section is required (summary, epics, other_tasks, body, blockers, handoff, tasks, or resolved)")
	}

	// Header polarity derivation.
	headerTemplate := deriveHeaderTemplate(
		isResolved,
		explicitTemplate,
		handoffType,
		hasBlockers,
		status,
	)

	headerTitle := deriveHeaderTitle(
		spec.Title,
		isResolved,
		handoffType,
		handoffRef,
	)
	headerTitle = truncateRunes(singleLine(headerTitle), 80)

	// 1-line header ONLY: no subtitle, no text_tag_list.
	header := map[string]any{
		"title":    map[string]any{"tag": "plain_text", "content": headerTitle},
		"template": headerTemplate,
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
	isResolved bool,
	explicitTemplate string,
	handoffType string,
	hasBlockers bool,
	status string,
) string {
	switch {
	case isResolved:
		return "grey"
	case explicitTemplate != "":
		return explicitTemplate
	case handoffType == "error" || status == "error":
		return "red"
	case handoffType == "decision" || handoffType == "action" || hasBlockers || status == "blocked":
		return "orange"
	case status == "done":
		return "green"
	default:
		return "blue"
	}
}

func stripHandoffTitlePrefix(title string) string {
	for _, prefix := range []string{
		"☑️ 已处理 · ",
		"🙋 待你决策 · ",
		"🛠 待你操作 · ",
		"⛔ 异常待处理 · ",
		"🙋 需要你 · ",
	} {
		if strings.HasPrefix(title, prefix) {
			return strings.TrimSpace(strings.TrimPrefix(title, prefix))
		}
	}
	return title
}

func applyTitlePrefix(base, prefix, emoji, keyword string) string {
	cleaned := singleLine(base)
	if cleaned == "" {
		return strings.TrimSuffix(prefix, " · ")
	}
	if strings.HasPrefix(cleaned, emoji) || strings.HasPrefix(cleaned, keyword) {
		return cleaned
	}
	stripped := stripHandoffTitlePrefix(cleaned)
	if stripped == "" {
		return strings.TrimSuffix(prefix, " · ")
	}
	return prefix + stripped
}

func deriveHeaderTitle(
	explicitTitle string,
	isResolved bool,
	handoffType string,
	handoffRef string,
) string {
	base := singleLine(explicitTitle)
	if handoffType != "" {
		subject := base
		if subject == "" {
			subject = handoffRef
		}
		if isResolved {
			return applyTitlePrefix(subject, "☑️ 已处理 · ", "☑️", "已处理")
		}
		switch handoffType {
		case "decision":
			return applyTitlePrefix(subject, "🙋 待你决策 · ", "🙋", "待你决策")
		case "action":
			return applyTitlePrefix(subject, "🛠 待你操作 · ", "🛠", "待你操作")
		case "error":
			return applyTitlePrefix(subject, "⛔ 异常待处理 · ", "⛔", "异常待处理")
		}
	}
	if base != "" {
		return base
	}
	if isResolved {
		return "☑️ 已处理"
	}
	return "📋 进展汇报"
}

func renderCardSpecEpics(epics []cardSpecEpic) ([]any, error) {
	out := make([]any, 0, len(epics))
	for i, ep := range epics {
		title := singleLine(ep.Title)
		if title == "" {
			return nil, fmt.Errorf("card_spec: epics[%d] requires 'title'", i)
		}
		summary := strings.TrimSpace(ep.Summary)
		if summary == "" {
			return nil, fmt.Errorf("card_spec: epics[%d] (%s) requires 'summary'", i, title)
		}
		color := strings.ToLower(strings.TrimSpace(ep.Color))
		if color == "" {
			color = cardSpecEpicPalette[i%len(cardSpecEpicPalette)]
		} else if !validFontColors[color] {
			return nil, fmt.Errorf("card_spec: epics[%d] (%s) has unknown color %q", i, title, ep.Color)
		}
		icon := singleLine(ep.Icon)
		if icon == "" {
			icon = cardSpecEpicIcons[i%len(cardSpecEpicIcons)]
		}
		progress := singleLine(string(ep.Progress))
		var line string
		if progress != "" {
			line = fmt.Sprintf("<font color='%s'>%s **%s · %s**</font>：%s", color, icon, title, progress, summary)
		} else {
			line = fmt.Sprintf("<font color='%s'>%s **%s**</font>：%s", color, icon, title, summary)
		}
		out = append(out, cardMD(line, "", ""))
	}
	return out, nil
}

func renderCardSpecOtherTasks(other cardSpecOtherTasks) (map[string]any, error) {
	summary := strings.TrimSpace(other.Summary)
	if summary == "" {
		return nil, nil
	}
	title := singleLine(other.Title)
	if title == "" {
		title = "其他任务"
	}
	icon := singleLine(other.Icon)
	if icon == "" {
		icon = "📌"
	}
	color := strings.ToLower(strings.TrimSpace(other.Color))
	if color == "" {
		color = "grey"
	} else if !validFontColors[color] {
		return nil, fmt.Errorf("card_spec: other_tasks has unknown color %q", other.Color)
	}
	line := fmt.Sprintf("<font color='%s'>%s **%s**</font>：%s", color, icon, title, summary)
	return cardMD(line, "", ""), nil
}

func renderCardSpecBlockers(blockers []string) map[string]any {
	lines := make([]string, 0, len(blockers))
	for _, b := range blockers {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	if len(lines) == 0 {
		return nil
	}
	if len(lines) == 1 {
		return cardMD(fmt.Sprintf("<font color='red'>🚧 **阻塞**</font>：%s", lines[0]), "", "")
	}
	var sb strings.Builder
	sb.WriteString("<font color='red'>🚧 **阻塞**</font>")
	for _, line := range lines {
		sb.WriteString("\n• ")
		sb.WriteString(line)
	}
	return cardMD(sb.String(), "", "")
}

type cardBaseAction struct {
	v     int
	card  string
	nonce string
}

func renderCardSpecHandoff(h cardSpecHandoff, base cardBaseAction, disabled bool) (map[string]any, string, string, error) {
	hType := strings.TrimSpace(h.Type)
	if hType != "decision" && hType != "action" && hType != "error" {
		return nil, "", "", fmt.Errorf("card_spec: handoff type must be decision, action, or error, got %q", hType)
	}
	ref := firstNonEmpty(h.Issue, h.ID, h.Task)
	if ref == "" {
		return nil, "", "", fmt.Errorf("card_spec: handoff (%s) requires 'issue', 'id', or 'task'", hType)
	}
	where := fmt.Sprintf("handoff (%s %s)", hType, ref)
	title := strings.TrimSpace(h.Title)
	if title == "" {
		return nil, "", "", fmt.Errorf("card_spec: %s requires 'title'", where)
	}
	task := firstNonEmpty(h.Task, h.Issue, h.ID)
	key := strings.TrimSpace(h.Key)
	if hType == "decision" && key == "" {
		key = task
	}

	style := cardSpecHandoffStyles[hType]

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
	if !disabled {
		if snoozed := strings.TrimSpace(h.Snoozed); snoozed != "" {
			children = append(children, cardMD(cardGrey(fmt.Sprintf("⏰ 已推迟，%s 再提醒", snoozed)), "", "notation"))
		}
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
			return nil, "", "", fmt.Errorf("card_spec: %s requires 'question'", where)
		}
		if len(h.Options) < 2 {
			return nil, "", "", fmt.Errorf("card_spec: %s needs at least two options", where)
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
			optLabel := singleLine(opt.Label)
			optEffect := strings.TrimSpace(opt.Effect)
			if optID == "" {
				return nil, "", "", fmt.Errorf("card_spec: %s option[%d] requires 'id'", where, oi)
			}
			if optLabel == "" {
				return nil, "", "", fmt.Errorf("card_spec: %s option[%d] requires 'label'", where, oi)
			}
			if optEffect == "" {
				return nil, "", "", fmt.Errorf("card_spec: %s option[%d] requires 'effect'", where, oi)
			}
			// opt.ID is callback-only and NEVER displayed in markdown or button labels.
			heading := fmt.Sprintf("**%s**", optLabel)
			if opt.Recommended && !strings.Contains(optLabel, "推荐") {
				heading += "  <font color='blue'>(推荐)</font>"
			}
			children = append(children, cardMD(fmt.Sprintf("%s\n%s", heading, cardGrey(optEffect)), "", ""))

			btnText := singleLine(opt.ButtonLabel)
			if btnText == "" {
				btnText = optLabel
			}
			if opt.Recommended && !strings.Contains(btnText, "推荐") {
				btnText += " (推荐)"
			}
			btnText = truncateButtonLabel(btnText, cardSpecMaxButtonRunes)

			isPrimary := opt.Recommended || !anyRecommended
			primary = append(primary, cardButton(btnText, cardButtonOptions{
				primary:  isPrimary,
				disabled: disabled,
				value:    makeValue("decision.choose", map[string]any{"key": key, "opt": optID}),
			}))
		}
	case "action":
		request := strings.TrimSpace(h.Request)
		if request == "" {
			return nil, "", "", fmt.Errorf("card_spec: %s requires 'request'", where)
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
			return nil, "", "", fmt.Errorf("card_spec: %s requires 'reason'", where)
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

	secondary := make([]any, 0, 1)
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
	if len(secondary) > 0 {
		children = append(children, cardButtonRow(secondary))
	}

	bg := cardSpecHandoffBG[hType]
	if disabled {
		bg = "grey"
	}
	return cardBox(children, bg), hType, ref, nil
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
		metaParts := make([]string, 0, 2)
		for _, part := range []string{t.Progress, t.Note} {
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

func singleLine(s string) string {
	if s == "" {
		return ""
	}
	replaced := strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ").Replace(s)
	return strings.Join(strings.Fields(replaced), " ")
}

func truncateButtonLabel(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-1]) + "…"
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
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
