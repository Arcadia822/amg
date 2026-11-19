package larksetup

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	tenantTokenPath = "/open-apis/auth/v3/tenant_access_token/internal"
	botInfoPath     = "/open-apis/bot/v3/info"
)

// CredentialError classifies one rejected or unreadable platform answer during
// the credential check. It never carries the App secret: the caller has to be
// able to print this error without leaking the one-time credential.
type CredentialError struct {
	Stage   string
	Status  int
	Code    int
	Message string
}

func (e *CredentialError) Error() string {
	stage := e.Stage
	if stage == "" {
		stage = "credential check"
	}
	detail := strings.TrimSpace(e.Message)
	switch {
	case e.Code != 0 && detail != "":
		return fmt.Sprintf("%s refused (status %d, code %d: %s)", stage, e.Status, e.Code, detail)
	case e.Code != 0:
		return fmt.Sprintf("%s refused (status %d, code %d)", stage, e.Status, e.Code)
	case detail != "":
		return fmt.Sprintf("%s refused (status %d: %s)", stage, e.Status, detail)
	default:
		return fmt.Sprintf("%s refused (status %d)", stage, e.Status)
	}
}

// ResolveBotOpenID proves that the freshly issued App ID and secret are usable
// before anything is written to the vault, then returns the App's own bot open
// id. A tenant token is required first because bot/v3/info is an App-identity
// endpoint.
//
// The secret only ever travels in the body of the token request. It is never
// placed in a URL, a header, a log line or an error.
func ResolveBotOpenID(ctx context.Context, httpClient *http.Client, openAPIURL, appID, appSecret string) (string, error) {
	appID = strings.TrimSpace(appID)
	appSecret = strings.TrimSpace(appSecret)
	if appID == "" || appSecret == "" {
		return "", fmt.Errorf("credential check needs both an App ID and an App Secret")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	base := strings.TrimSpace(openAPIURL)
	if base == "" {
		base = DefaultOpenAPIURL
	}
	base = strings.TrimRight(base, "/")

	token, err := tenantToken(ctx, httpClient, base, appID, appSecret)
	if err != nil {
		return "", err
	}
	return botOpenID(ctx, httpClient, base, token)
}

func tenantToken(ctx context.Context, httpClient *http.Client, base, appID, appSecret string) (string, error) {
	payload, err := json.Marshal(map[string]string{"app_id": appID, "app_secret": appSecret})
	if err != nil {
		return "", fmt.Errorf("encode credential request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+tenantTokenPath, bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("build credential request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("credential endpoint unreachable: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var answer struct {
		Code              int    `json:"code"`
		Msg               string `json:"msg"`
		TenantAccessToken string `json:"tenant_access_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&answer); err != nil {
		return "", fmt.Errorf("credential endpoint answered status %d with an unreadable body", resp.StatusCode)
	}
	if resp.StatusCode >= 300 || answer.Code != 0 {
		return "", &CredentialError{Stage: "tenant access token request", Status: resp.StatusCode, Code: answer.Code, Message: answer.Msg}
	}
	token := strings.TrimSpace(answer.TenantAccessToken)
	if token == "" {
		return "", fmt.Errorf("credential endpoint returned no tenant access token")
	}
	return token, nil
}

func botOpenID(ctx context.Context, httpClient *http.Client, base, token string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+botInfoPath, nil)
	if err != nil {
		return "", fmt.Errorf("build bot identity request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("bot identity endpoint unreachable: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var answer struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Bot  struct {
			OpenID string `json:"open_id"`
		} `json:"bot"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&answer); err != nil {
		return "", fmt.Errorf("bot identity endpoint answered status %d with an unreadable body", resp.StatusCode)
	}
	if resp.StatusCode >= 300 || answer.Code != 0 {
		return "", &CredentialError{Stage: "bot identity request", Status: resp.StatusCode, Code: answer.Code, Message: answer.Msg}
	}
	openID := strings.TrimSpace(answer.Bot.OpenID)
	if openID == "" {
		return "", fmt.Errorf("bot identity endpoint returned no open id: the app has no bot capability enabled")
	}
	return openID, nil
}
