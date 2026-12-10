package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResourceCLIOwnerBindUnbindStripsSessionAndTokenHeaders(t *testing.T) {
	type capturedRequest struct {
		Method    string
		Path      string
		SessionID string
		Auth      string
		OwnerID   string
	}
	var requests []capturedRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		var payload struct {
			OwnerID string `json:"owner_id"`
		}
		if len(strings.TrimSpace(string(body))) > 0 {
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Fatalf("decode body: %v", err)
			}
		}
		requests = append(requests, capturedRequest{
			Method:    r.Method,
			Path:      r.URL.Path,
			SessionID: r.Header.Get("X-AMG-Session-ID"),
			Auth:      r.Header.Get("Authorization"),
			OwnerID:   payload.OwnerID,
		})
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":       "feishu_1",
			"owner_id": payload.OwnerID,
		})
	}))
	defer server.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AMG_SESSION_ID", "sess_should_not_be_sent")
	t.Setenv("AMG_TOKEN_FILE", tokenFile)

	out := captureStdout(t, func() {
		if err := runResource([]string{"owner", "lark", "feishu_1", "--url", server.URL}); err != nil {
			t.Fatalf("resource owner: %v", err)
		}
	})
	if !strings.Contains(out, `"id":"feishu_1"`) {
		t.Fatalf("unexpected owner output: %s", out)
	}

	if err := runResource([]string{"bind", "lark", "feishu_1", "--owner", "cloudwise-bi.luna", "--url", server.URL}); err != nil {
		t.Fatalf("resource bind: %v", err)
	}
	if err := runResource([]string{"unbind", "lark", "feishu_1", "--owner", "cloudwise-bi.luna", "--url", server.URL}); err != nil {
		t.Fatalf("resource unbind: %v", err)
	}

	if len(requests) != 3 {
		t.Fatalf("got %d requests, want 3", len(requests))
	}
	want := []capturedRequest{
		{Method: http.MethodGet, Path: "/api/v1/apps/lark/resources/feishu_1/owner"},
		{Method: http.MethodPut, Path: "/api/v1/apps/lark/resources/feishu_1/owner", OwnerID: "cloudwise-bi.luna"},
		{Method: http.MethodDelete, Path: "/api/v1/apps/lark/resources/feishu_1/owner", OwnerID: "cloudwise-bi.luna"},
	}
	for i := range want {
		if requests[i] != want[i] {
			t.Fatalf("request %d = %+v, want %+v", i, requests[i], want[i])
		}
	}
}
