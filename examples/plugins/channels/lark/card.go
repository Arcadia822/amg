package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
)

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

// renderMarkdownCard builds a Feishu Schema 2.0 interactive card carrying the
// message body as a Markdown element (and an optional plain-text header when
// title is non-empty).
func renderMarkdownCard(title, content string) (string, error) {
	card := map[string]any{
		"schema": "2.0",
		"config": map[string]any{"wide_screen_mode": true},
		"body": map[string]any{
			"direction": "vertical",
			"elements": []any{
				map[string]any{
					"tag":     "markdown",
					"content": content,
				},
			},
		},
	}
	if trimmedTitle := strings.TrimSpace(title); trimmedTitle != "" {
		card["header"] = map[string]any{
			"template": "blue",
			"title": map[string]any{
				"tag":     "plain_text",
				"content": truncateRunes(trimmedTitle, 80),
			},
		}
	}
	raw, err := json.Marshal(card)
	if err != nil {
		return "", fmt.Errorf("render markdown card: %w", err)
	}
	if len(raw) > maxCardBytes {
		return "", fmt.Errorf("rendered card is %d bytes, over the %d byte budget", len(raw), maxCardBytes)
	}
	return string(raw), nil
}

// normalizeSchema2Card validates a caller-supplied custom card JSON object,
// enforcing the Feishu Schema 2.0 marker and the platform payload size budget.
func normalizeSchema2Card(raw string) (string, error) {
	trimmed, err := normalizeCard(raw)
	if err != nil || trimmed == "" {
		return trimmed, err
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return "", fmt.Errorf("card must be a JSON object: %v", err)
	}
	schema, _ := obj["schema"].(string)
	if strings.TrimSpace(schema) != "2.0" {
		return "", fmt.Errorf("custom card must declare Feishu Schema 2.0 (\"schema\": \"2.0\")")
	}
	return trimmed, nil
}
