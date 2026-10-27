package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

// The credential endpoint comes from the SDK's own constant, so this file cannot
// drift from the transport it configures. It is called here rather than left to the
// SDK's message client for one reason: Core's ask contract needs "the question
// certainly never left" as a distinct outcome, and a token failure that happens
// inside the send is indistinguishable from a send that timed out after the request
// was written. Fetching the credential first makes every token failure a definite
// non-send.

// tokenRefreshMargin keeps a cached token from expiring mid-send.
const tokenRefreshMargin = 60 * time.Second

// tokenSource holds the one tenant access token this process uses. The token lives
// only in memory: it is never written to a document, an event or a log line, and
// it is discarded with the process.
type tokenSource struct {
	mu     sync.Mutex
	client *http.Client
	domain string
	appID  string
	secret string

	token     string
	expiresAt time.Time
}

func newTokenSource(client *http.Client, domain, appID, secret string) *tokenSource {
	return &tokenSource{client: client, domain: domain, appID: appID, secret: secret}
}

// invalidate drops the cached token, so the next call fetches a fresh one.
func (t *tokenSource) invalidate() {
	t.mu.Lock()
	t.token = ""
	t.expiresAt = time.Time{}
	t.mu.Unlock()
}

// get returns a usable tenant access token, fetching one when the cache is empty
// or about to expire. Every failure means the same thing to the caller: no request
// was made with this credential, so a question that needed it was never sent.
func (t *tokenSource) get(ctx context.Context) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.token != "" && time.Now().Before(t.expiresAt) {
		return t.token, nil
	}

	body, err := json.Marshal(map[string]string{"app_id": t.appID, "app_secret": t.secret})
	if err != nil {
		return "", fmt.Errorf("encode credential request: %w", err)
	}
	url := strings.TrimRight(t.domain, "/") + larkcore.TenantAccessTokenInternalUrlPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("build credential request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := t.client.Do(req)
	if err != nil {
		// The request never produced an answer. Whatever reached the platform, it
		// was a credential request, not the question.
		return "", fmt.Errorf("credential endpoint unreachable: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	// The documented answer carries the token and the expiry at the top level. Only
	// the fields this process needs are decoded, so a future addition to the body
	// cannot be mistaken for a credential.
	var payload struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
		Expire            int    `json:"expire"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return "", fmt.Errorf("credential endpoint answered status %d with an unreadable body", resp.StatusCode)
	}
	if resp.StatusCode >= 300 || payload.Code != 0 {
		return "", fmt.Errorf("credential endpoint refused the App (status %d, code %d: %s)",
			resp.StatusCode, payload.Code, strings.TrimSpace(payload.Msg))
	}
	if payload.TenantAccessToken == "" {
		return "", fmt.Errorf("credential endpoint returned no tenant access token")
	}

	ttl := time.Duration(payload.Expire) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	if ttl > tokenRefreshMargin {
		ttl -= tokenRefreshMargin
	}
	t.token = payload.TenantAccessToken
	t.expiresAt = time.Now().Add(ttl)
	return t.token, nil
}
