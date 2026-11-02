package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
)

// Target schemes a question may name. The syntax is strict on purpose: an
// unparseable target is a definite refusal Core can clean up, and a target that
// guessed would send a question into a conversation nobody chose.
const (
	targetSchemeChat   = "chat"
	targetSchemeUser   = "user"
	targetSchemeThread = "thread"
)

// Platform id shapes. Feishu open ids are prefixed by kind, so the prefix is part
// of the target grammar: "chat:ou_..." is a mistake worth refusing instead of
// sending to whatever the id happens to name.
var (
	chatIDPattern   = regexp.MustCompile(`^oc_[A-Za-z0-9_-]+$`)
	userIDPattern   = regexp.MustCompile(`^ou_[A-Za-z0-9_-]+$`)
	threadIDPattern = regexp.MustCompile(`^om_[A-Za-z0-9_-]+$`)
)

// questionTarget is one parsed target: where the question card goes.
type questionTarget struct {
	scheme string
	id     string
}

// parseTarget reads one target string. Exactly one "scheme:id" form is accepted.
func parseTarget(raw string) (questionTarget, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return questionTarget{}, fmt.Errorf("target is empty: use chat:oc_..., user:ou_... or thread:om_...")
	}
	scheme, id, found := strings.Cut(value, ":")
	if !found {
		return questionTarget{}, fmt.Errorf("target %q must be chat:oc_..., user:ou_... or thread:om_...", raw)
	}
	scheme = strings.ToLower(strings.TrimSpace(scheme))
	id = strings.TrimSpace(id)
	switch scheme {
	case targetSchemeChat:
		if !chatIDPattern.MatchString(id) {
			return questionTarget{}, fmt.Errorf("target %q: a chat id is oc_ followed by the platform id", raw)
		}
	case targetSchemeUser:
		if !userIDPattern.MatchString(id) {
			return questionTarget{}, fmt.Errorf("target %q: a user id is ou_ followed by the platform id", raw)
		}
	case targetSchemeThread:
		if !threadIDPattern.MatchString(id) {
			return questionTarget{}, fmt.Errorf("target %q: a thread reply targets a message id om_ followed by the platform id", raw)
		}
	default:
		return questionTarget{}, fmt.Errorf("target %q: scheme must be chat, user or thread", raw)
	}
	return questionTarget{scheme: scheme, id: id}, nil
}

// chatID is the conversation a question belongs to. A reply targets a message, so
// the conversation is learned from the platform answer rather than from the target;
// an empty value means "not known yet" and is only used before the send.
func (t questionTarget) chatID() string {
	if t.scheme == targetSchemeChat {
		return t.id
	}
	return ""
}

// askOptionLimit mirrors Core's own bound. A card with more buttons than a person
// can read is a question that cannot be answered unambiguously.
const askOptionLimit = 20

// cardButtonLimit is how many buttons one action row holds. Feishu lays buttons out
// per row, and a row of more than a handful is unreadable on a phone.
const cardButtonLimit = 4

// validateQuestion checks the parts of a question this channel can refuse before
// anything is written or sent.
func validateQuestion(req model.AskRequest) error {
	if strings.TrimSpace(req.CorrelationID) == "" {
		return fmt.Errorf("question has no correlation id")
	}
	if strings.TrimSpace(req.Question) == "" {
		return fmt.Errorf("question body is empty")
	}
	if len(req.Options) > askOptionLimit {
		return fmt.Errorf("question declares %d options, the limit is %d", len(req.Options), askOptionLimit)
	}
	seen := make(map[string]bool, len(req.Options))
	for i, option := range req.Options {
		if strings.TrimSpace(option.ID) == "" || strings.TrimSpace(option.Label) == "" {
			return fmt.Errorf("option %d needs a non-empty id and label", i)
		}
		if seen[option.ID] {
			return fmt.Errorf("option id %q appears twice", option.ID)
		}
		seen[option.ID] = true
	}
	return nil
}

// questionCard renders the interactive card that carries one question.
//
// The card is deliberately plain: a title with the question, one row of buttons per
// group of options, and - when the question declares no options - a note telling the
// reader to answer in the thread. Each button's value carries the correlation and the
// option id and nothing else, so a click can be attributed without the card ever
// holding a secret.
func questionCard(req model.AskRequest) (string, error) {
	title := strings.TrimSpace(req.Question)
	elements := make([]any, 0, len(req.Options)/cardButtonLimit+2)

	// A question asked through a direct chat needs the conversation named in the
	// card too: the reader may see several questions from the same bot.
	header := map[string]any{
		"template": "blue",
		"title":    map[string]any{"tag": "plain_text", "content": truncateRunes(title, 80)},
	}
	if len(title) > 80 {
		elements = append(elements, markdownElement(title))
	}
	if req.Deadline != nil {
		elements = append(elements, map[string]any{
			"tag": "note",
			"elements": []any{map[string]any{
				"tag":     "plain_text",
				"content": "截止时间：" + req.Deadline.UTC().Format("2006-01-02 15:04") + " UTC",
			}},
		})
	}

	if len(req.Options) == 0 {
		elements = append(elements, map[string]any{
			"tag": "note",
			"elements": []any{map[string]any{
				"tag":     "plain_text",
				"content": "请在本消息的线程中回复作答",
			}},
		})
	}

	for start := 0; start < len(req.Options); start += cardButtonLimit {
		end := min(start+cardButtonLimit, len(req.Options))
		buttons := make([]any, 0, end-start)
		for _, option := range req.Options[start:end] {
			buttons = append(buttons, map[string]any{
				"tag":  "button",
				"type": "default",
				"text": map[string]any{"tag": "plain_text", "content": truncateRunes(option.Label, 40)},
				"value": map[string]any{
					cardValueCorrelation: req.CorrelationID,
					cardValueOption:      option.ID,
				},
			})
		}
		elements = append(elements, map[string]any{
			"tag":     "action",
			"actions": buttons,
		})
	}

	card := map[string]any{
		"config":   map[string]any{"wide_screen_mode": true, "update_multi": true},
		"header":   header,
		"elements": elements,
	}
	raw, err := json.Marshal(card)
	if err != nil {
		return "", fmt.Errorf("render question card: %w", err)
	}
	return string(raw), nil
}

func markdownElement(text string) map[string]any {
	return map[string]any{
		"tag":  "div",
		"text": map[string]any{"tag": "lark_md", "content": text},
	}
}

// laneStateText is what the status card says about one reachability state. The
// wording never promises delivery: "online" says where a message goes, and
// "offline" says plainly that a message stays in the thread instead of being
// replayed into the session. A reader must be able to tell whether a reply will
// reach the session without asking the bot.
var laneStateText = map[string]string{
	channel.LaneStateConnecting: "订阅建立中，请稍候回复",
	channel.LaneStateOnline:     "准备就绪，消息可即时送达",
	channel.LaneStateOffline:    "进程未连接，新消息保留不自动补发",
	channel.LaneStateEnded:      "会话已终止，不再接收新消息",
	channel.LaneStateUnknown:    "无法确认连通性",
}

var laneStateBadge = map[string]string{
	channel.LaneStateConnecting: `<text_tag color="orange">⏳ 准备中</text_tag>`,
	channel.LaneStateOnline:     `<text_tag color="green">● 在线</text_tag>`,
	channel.LaneStateOffline:    `<text_tag color="red">✕ 离线</text_tag>`,
	channel.LaneStateEnded:      `<text_tag color="neutral">○ 已结束</text_tag>`,
	channel.LaneStateUnknown:    `<text_tag color="blue">? 状态未知</text_tag>`,
}

var laneStateTitleLabel = map[string]string{
	channel.LaneStateConnecting: "⏳ 准备中",
	channel.LaneStateOnline:     "● 在线",
	channel.LaneStateOffline:    "✕ 离线",
	channel.LaneStateEnded:      "○ 已结束",
	channel.LaneStateUnknown:    "? 状态未知",
}

var laneStateTemplate = map[string]string{
	channel.LaneStateConnecting: "orange",
	channel.LaneStateOnline:     "green",
	channel.LaneStateOffline:    "carmine",
	channel.LaneStateEnded:      "grey",
	channel.LaneStateUnknown:    "blue",
}

var laneStateFooter = map[string]string{
	channel.LaneStateConnecting: `<font color="grey">⏳ 提示：通道正在建立，请稍候回复；生效后卡片将自动更新为「在线」。</font>`,
	channel.LaneStateOnline:     `<font color="grey">💡 提示：在当前话题直接回复，消息将实时送入会话并触发响应。</font>`,
	channel.LaneStateOffline:    `<font color="grey">⚠️ 提示：会话当前离线，发送的消息将保存在线程中，重连后不会自动补发。</font>`,
	channel.LaneStateEnded:      `<font color="grey">会话已显式终止，不再接收新消息。</font>`,
	channel.LaneStateUnknown:    `<font color="grey">无法获取会话连通性事实，消息可能无法即时送达。</font>`,
}

func escapeMarkdownPipe(s string) string {
	return strings.ReplaceAll(s, "|", "\\|")
}

func laneCard(lane channel.Lane, state string, fact *model.SessionFact, title string) (string, error) {
	if !channel.ValidLaneState(state) {
		return "", fmt.Errorf("render lane card: unknown state %q", state)
	}
	headerTitle := strings.TrimSpace(title)
	if headerTitle == "" && fact != nil && strings.TrimSpace(fact.Title) != "" {
		headerTitle = strings.TrimSpace(fact.Title)
	}
	if headerTitle == "" {
		headerTitle = "飞书线程 · " + lane.ID
	}

	taskName := headerTitle
	if fact != nil && fact.Title != "" {
		taskName = fact.Title
	}
	if !strings.HasPrefix(taskName, "【AMG】") {
		taskName = "【AMG】 " + taskName
	}
	harness := "omp"
	workspace := "未指定"
	lastSeen := "刚刚"
	if fact != nil {
		if fact.Harness != "" {
			harness = fact.Harness
		}
		if fact.Workspace != "" {
			workspace = fact.Workspace
		}
		if fact.EndpointSeenAt != nil && !fact.EndpointSeenAt.IsZero() {
			lastSeen = fact.EndpointSeenAt.UTC().Format("2006-01-02 15:04") + " UTC"
		}
	}

	host, _ := os.Hostname()
	if host == "" {
		host = "localhost"
	}

	statusDesc := laneStateText[state]
	statusBadge := laneStateBadge[state]

	mainTable := fmt.Sprintf("| 属性 | 详情 |\n| :--- | :--- |\n| **运行底座** | `%s` |\n| **执行主机** | `%s` |\n| **连通说明** | %s %s |",
		escapeMarkdownPipe(harness),
		escapeMarkdownPipe(host),
		statusBadge,
		statusDesc,
	)

	collapsibleTable := fmt.Sprintf("| 底层字段 | 标识值 |\n| :--- | :--- |\n| **会话 ID** | `%s` |\n| **通道地址** | `%s` |\n| **工作目录** | `%s` |\n| **话题线程** | `%s` |\n| **Lane 标识** | `%s` |\n| **最近活跃** | %s |",
		lane.SessionID,
		lane.Channel,
		escapeMarkdownPipe(workspace),
		lane.ThreadID,
		lane.ID,
		lastSeen,
	)

	elements := []any{
		map[string]any{
			"tag":     "markdown",
			"content": mainTable,
		},
		map[string]any{
			"tag": "collapsible_panel",
			"header": map[string]any{
				"title": map[string]any{"tag": "plain_text", "content": "展开底层标识与调试详情"},
			},
			"elements": []any{
				map[string]any{
					"tag":     "markdown",
					"content": collapsibleTable,
				},
			},
		},
		map[string]any{
			"tag":     "markdown",
			"content": laneStateFooter[state],
		},
	}

	fullTitle := fmt.Sprintf("%s · %s", taskName, laneStateTitleLabel[state])
	card := map[string]any{
		"schema": "2.0",
		"config": map[string]any{"wide_screen_mode": true, "update_multi": true},
		"header": map[string]any{
			"template": laneStateTemplate[state],
			"title":    map[string]any{"tag": "plain_text", "content": truncateRunes(fullTitle, 80)},
		},
		"body": map[string]any{
			"direction": "vertical",
			"elements":  elements,
		},
	}
	raw, err := json.Marshal(card)
	if err != nil {
		return "", fmt.Errorf("render lane card: %w", err)
	}
	return string(raw), nil
}

// shortSession keeps enough of a session id to identify it in a card without
// printing the whole identifier a human would have to compare character by
// character.
func shortSession(sessionID string) string {
	trimmed := strings.TrimSpace(sessionID)
	if len(trimmed) <= 12 {
		return trimmed
	}
	return trimmed[:12]
}

// truncateRunes shortens a label without splitting a rune, so a card never carries
// half a character.
func truncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}
