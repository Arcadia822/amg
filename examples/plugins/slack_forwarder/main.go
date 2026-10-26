package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/arcadia/amg/pkg/model"
	"github.com/arcadia/amg/pkg/plugin"
)

var httpClient = &http.Client{
	Timeout: 5 * time.Second,
}

func main() {
	handlers := &plugin.Handlers{
		Behaviors: []string{"slack_forward"},
		Dispatch:  forwardToSlack,
	}
	if err := plugin.Serve(handlers); err != nil {
		fmt.Fprintf(os.Stderr, "slack_forwarder: %v\n", err)
		os.Exit(1)
	}
}

// forwardToSlack delivers one behavior event to the configured webhook. A
// missing endpoint or a non-2xx answer is an explicit error: the forwarder
// never reports a delivery it did not perform.
func forwardToSlack(ctx context.Context, event model.BehaviorEvent) error {
	endpoint := os.Getenv("SLACK_WEBHOOK_URL")
	if endpoint == "" {
		endpoint = os.Getenv("WEBHOOK_URL")
	}
	if endpoint == "" {
		return fmt.Errorf("missing webhook endpoint: SLACK_WEBHOOK_URL or WEBHOOK_URL environment variable is not configured")
	}

	payload := map[string]any{
		"text": fmt.Sprintf("[%s] %s: %s",
			event.Event.AppID, event.Event.Summary.Title, event.Event.Summary.Body),
		"event_id":      event.Event.ID,
		"subscriber_id": event.SubscriberID,
		"point":         event.Point,
		"timestamp":     time.Now().UTC().Format(time.RFC3339),
	}
	rawBody, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal forward payload: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
	if err != nil {
		return fmt.Errorf("create http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", "AMG-Slack-Forwarder/1.0")

	httpResp, err := httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("webhook delivery failed: %w", err)
	}
	defer httpResp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(httpResp.Body, 1024))
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return fmt.Errorf("webhook endpoint returned status %d: %s", httpResp.StatusCode, string(respBody))
	}
	return nil
}
