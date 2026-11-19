package larksetup

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestResolveBotOpenIDUsesTokenThenBotInfo(t *testing.T) {
	const appID = "cli_test"
	const appSecret = "super-secret-value"
	const token = "tenant-token"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case tenantTokenPath:
			if r.Method != http.MethodPost {
				t.Errorf("token request method = %s", r.Method)
			}
			var body map[string]string
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode token body: %v", err)
			}
			if body["app_id"] != appID || body["app_secret"] != appSecret {
				t.Errorf("token body = %v", body)
			}
			if r.URL.Query().Get("app_secret") != "" {
				t.Errorf("app secret leaked into the query string")
			}
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"` + token + `","expire":7200}`))
		case botInfoPath:
			if r.Header.Get("Authorization") != "Bearer "+token {
				t.Errorf("bot info authorization = %q", r.Header.Get("Authorization"))
			}
			_, _ = w.Write([]byte(`{"code":0,"bot":{"open_id":"ou_bot"}}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	openID, err := ResolveBotOpenID(context.Background(), server.Client(), server.URL, appID, appSecret)
	if err != nil {
		t.Fatalf("ResolveBotOpenID: %v", err)
	}
	if openID != "ou_bot" {
		t.Fatalf("open id = %q", openID)
	}
}

func TestResolveBotOpenIDClassifiesRefusalsWithoutLeakingTheSecret(t *testing.T) {
	const appSecret = "super-secret-value"
	cases := []struct {
		name string
		path string
		body string
		code int
	}{
		{name: "token rejected", path: tenantTokenPath, body: `{"code":10014,"msg":"app secret invalid"}`, code: 10014},
		{name: "bot info rejected", path: botInfoPath, body: `{"code":99991663,"msg":"tenant access token invalid"}`, code: 99991663},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tenantTokenPath && tc.path == botInfoPath {
					_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"tenant-token"}`))
					return
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			_, err := ResolveBotOpenID(context.Background(), server.Client(), server.URL, "cli_test", appSecret)
			if err == nil {
				t.Fatalf("ResolveBotOpenID accepted %s", tc.body)
			}
			var credentialErr *CredentialError
			if !errors.As(err, &credentialErr) || credentialErr.Code != tc.code {
				t.Fatalf("error = %v, want credential code %d", err, tc.code)
			}
			if strings.Contains(err.Error(), appSecret) {
				t.Fatalf("error leaked the app secret: %v", err)
			}
		})
	}
}

func TestResolveBotOpenIDRejectsAnAnswerWithoutIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == tenantTokenPath {
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"tenant-token"}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":0,"bot":{}}`))
	}))
	defer server.Close()

	_, err := ResolveBotOpenID(context.Background(), server.Client(), server.URL, "cli_test", "secret")
	if err == nil || !strings.Contains(err.Error(), "bot capability") {
		t.Fatalf("error = %v, want a missing-bot-capability explanation", err)
	}
}

func TestResolveBotOpenIDRejectsUnreadableAnswers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{`)
	}))
	defer server.Close()

	_, err := ResolveBotOpenID(context.Background(), server.Client(), server.URL, "cli_test", "secret")
	if err == nil || !strings.Contains(err.Error(), "unreadable") {
		t.Fatalf("error = %v, want an unreadable-answer error", err)
	}
}
