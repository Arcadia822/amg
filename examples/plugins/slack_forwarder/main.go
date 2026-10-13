package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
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

var httpClient = &http.Client{
	Timeout: 5 * time.Second,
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
				"plugin_id":        "slack_forwarder",
				"behaviors":        []string{"slack_forward"},
			}

		case "apps":
			// Pure downstream behavior plugin: no apps declared
			resp.Result = []any{}

		case "dispatch":
			var event struct {
				Point        string         `json:"point"`
				SubscriberID string         `json:"subscriber_id"`
				BehaviorIDs  []string       `json:"behavior_ids"`
				Event        map[string]any `json:"event"`
				Notification map[string]any `json:"notification,omitempty"`
			}
			if err := json.Unmarshal(req.Params, &event); err != nil {
				resp.Error = map[string]any{
					"code":    -32602,
					"message": fmt.Sprintf("invalid params: %v", err),
				}
				break
			}

			// Endpoint configuration from environment variable
			endpoint := os.Getenv("SLACK_WEBHOOK_URL")
			if endpoint == "" {
				endpoint = os.Getenv("WEBHOOK_URL")
			}
			if endpoint == "" {
				// Strict verification: missing endpoint is an explicit error, no fake success
				resp.Error = map[string]any{
					"code":    -32001,
					"message": "missing webhook endpoint: SLACK_WEBHOOK_URL or WEBHOOK_URL environment variable is not configured",
				}
				break
			}

			summary, _ := event.Event["summary"].(map[string]any)
			title, _ := summary["title"].(string)
			body, _ := summary["body"].(string)

			payload := map[string]any{
				"text":          fmt.Sprintf("[%s] %s: %s", event.Event["app_id"], title, body),
				"event_id":      event.Event["id"],
				"subscriber_id": event.SubscriberID,
				"point":         event.Point,
				"timestamp":     time.Now().UTC().Format(time.RFC3339),
			}

			rawBody, err := json.Marshal(payload)
			if err != nil {
				resp.Error = map[string]any{
					"code":    -32603,
					"message": fmt.Sprintf("marshal forward payload: %v", err),
				}
				break
			}

			httpReq, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(rawBody))
			if err != nil {
				resp.Error = map[string]any{
					"code":    -32000,
					"message": fmt.Sprintf("create http request: %v", err),
				}
				break
			}
			httpReq.Header.Set("Content-Type", "application/json")
			httpReq.Header.Set("User-Agent", "AMG-Slack-Forwarder/1.0")

			httpResp, err := httpClient.Do(httpReq)
			if err != nil {
				resp.Error = map[string]any{
					"code":    -32000,
					"message": fmt.Sprintf("webhook delivery failed: %v", err),
				}
				break
			}
			defer httpResp.Body.Close()

			respBody, _ := io.ReadAll(io.LimitReader(httpResp.Body, 1024))
			if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
				resp.Error = map[string]any{
					"code":    -32000,
					"message": fmt.Sprintf("webhook endpoint returned status %d: %s", httpResp.StatusCode, string(respBody)),
				}
				break
			}

			resp.Result = map[string]any{
				"success":     true,
				"status_code": httpResp.StatusCode,
				"endpoint":    endpoint,
			}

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
