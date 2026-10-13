package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

type jsonrpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type jsonrpcResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Result  any    `json:"result,omitempty"`
	Error   any    `json:"error,omitempty"`
}

var sentrySchema = map[string]any{
	"$schema": "https://json-schema.org/draft/2020-12/schema",
	"title":   "SentryEvent",
	"type":    "object",
	"properties": map[string]any{
		"type": map[string]any{
			"type": "string",
			"enum": []string{"issue.created", "issue.resolved"},
		},
		"data": map[string]any{
			"type": "object",
			"properties": map[string]any{
				"action": map[string]any{
					"type": "string",
					"enum": []string{"created", "resolved"},
				},
				"issue": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"id":    map[string]any{"type": "string"},
						"title": map[string]any{"type": []string{"string", "null"}},
						"level": map[string]any{
							"type": []string{"string", "null"},
							"enum": []any{"fatal", "error", "warning", "info", nil},
						},
						"project": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"slug": map[string]any{"type": "string"},
							},
						},
					},
				},
			},
		},
	},
}

func truncateRunes(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes])
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var req jsonrpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}

		resp := jsonrpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
		}

		switch req.Method {
		case "initialize":
			resp.Result = map[string]any{
				"protocol_version": 1,
				"plugin_id":        "sentry",
			}

		case "apps":
			resp.Result = []map[string]any{
				{
					"id":        "sentry",
					"name":      "Sentry",
					"icon":      "sentry.png",
					"plugin_id": "sentry",
					"enabled":   true,
					"schema":    sentrySchema,
				},
			}

		case "recognize":
			var p struct {
				Headers map[string]string `json:"headers"`
				Body    json.RawMessage   `json:"body"`
			}
			_ = json.Unmarshal(req.Params, &p)

			isSentry := false
			for k, v := range p.Headers {
				if strings.ToLower(k) == "sentry-hook-resource" && v == "issue" {
					isSentry = true
					break
				}
			}

			if !isSentry {
				var bodyMap map[string]any
				if json.Unmarshal(p.Body, &bodyMap) == nil {
					if _, hasIssue := bodyMap["issue"]; hasIssue {
						isSentry = true
					}
				}
			}

			if !isSentry {
				resp.Result = map[string]any{"recognized": false}
			} else {
				now := time.Now().UTC()
				ev := map[string]any{
					"app_id":      "sentry",
					"type":        "issue.created",
					"occurred_at": now,
					"received_at": now,
					"data":        p.Body,
					"source": map[string]any{
						"platform": "sentry",
						"verified": false,
						"headers":  p.Headers,
					},
				}
				resp.Result = map[string]any{
					"recognized": true,
					"event":      ev,
				}
			}

		case "normalize":
			var p struct {
				AppID string         `json:"app_id"`
				Event map[string]any `json:"event"`
			}
			_ = json.Unmarshal(req.Params, &p)

			ev := p.Event
			var dataMap map[string]any
			if rawData, ok := ev["data"].(string); ok {
				_ = json.Unmarshal([]byte(rawData), &dataMap)
			} else if m, ok := ev["data"].(map[string]any); ok {
				dataMap = m
			}

			action, _ := dataMap["action"].(string)
			if action == "" {
				action = "created"
			}
			issue, _ := dataMap["issue"].(map[string]any)
			issueID, _ := issue["id"].(string)
			issueTitle, _ := issue["title"].(string)
			issueLevel, _ := issue["level"].(string)
			project, _ := issue["project"].(map[string]any)
			projectSlug, _ := project["slug"].(string)

			title := fmt.Sprintf("[Sentry] %s in %s", issueLevel, projectSlug)
			body := issueTitle

			ev["summary"] = map[string]any{
				"title": truncateRunes(title, 40),
				"body":  truncateRunes(body, 120),
			}
			ev["merge_key"] = fmt.Sprintf("sentry:issue:%s", issueID)
			ev["dedup_key"] = fmt.Sprintf("sentry:%s:%s", issueID, action)

			resp.Result = map[string]any{"event": ev}

		case "shutdown":
			resp.Result = map[string]any{"ok": true}
			out, _ := json.Marshal(resp)
			fmt.Println(string(out))
			os.Exit(0)

		default:
			resp.Error = map[string]any{
				"code":    -32601,
				"message": "method not found",
			}
		}

		out, _ := json.Marshal(resp)
		fmt.Println(string(out))
	}
}
