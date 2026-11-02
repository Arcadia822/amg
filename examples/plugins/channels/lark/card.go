package main

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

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
	channel.LaneStateOnline:  "会话在线：这条线程的新消息会送到该会话。",
	channel.LaneStateOffline: "会话离线：新消息会保留在这条线程里，不会自动重放到会话；会话重新连接后也不会补发。",
	channel.LaneStateEnded:   "会话已结束：这条线程不再送到任何会话。",
	channel.LaneStateUnknown: "会话状态未知：无法确认这条线程的消息能否送到会话。",
}

// laneStateTemplate is the header colour of each state. Colour is a summary, never
// the only signal: the body always spells the state out.
var laneStateTemplate = map[string]string{
	channel.LaneStateOnline:  "green",
	channel.LaneStateOffline: "orange",
	channel.LaneStateEnded:   "grey",
	channel.LaneStateUnknown: "blue",
}

// laneCard renders the status card of one lane. It is the only card this App
// patches: the same message shows the session's reachability for as long as the
// lane is open, so a human reading the thread sees the current state instead of
// the state at creation. It carries no form and no button: answering happens by
// replying in the thread.
func laneCard(lane channel.Lane, state, title string, seenAt *time.Time) (string, error) {
	if !channel.ValidLaneState(state) {
		return "", fmt.Errorf("render lane card: unknown state %q", state)
	}
	headerTitle := strings.TrimSpace(title)
	if headerTitle == "" {
		headerTitle = "飞书线程 · " + lane.ID
	}
	lastSeen := "未观测到连接"
	if seenAt != nil && !seenAt.IsZero() {
		lastSeen = seenAt.UTC().Format("2006-01-02 15:04") + " UTC"
	}
	body := fmt.Sprintf("%s\n\n会话 `%s` · lane `%s`\n最近在线：%s",
		laneStateText[state], shortSession(lane.SessionID), lane.ID, lastSeen)
	card := map[string]any{
		"config": map[string]any{"wide_screen_mode": true, "update_multi": true},
		"header": map[string]any{
			"template": laneStateTemplate[state],
			"title":    map[string]any{"tag": "plain_text", "content": truncateRunes(headerTitle, 80)},
		},
		"elements": []any{markdownElement(body)},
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
