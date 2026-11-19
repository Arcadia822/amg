package larksetup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBeginRequestsDeviceAuthorization(t *testing.T) {
	var gotForm map[string]string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != registrationPath {
			t.Errorf("begin sent %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/x-www-form-urlencoded") {
			t.Errorf("begin content type = %q", got)
		}
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse begin form: %v", err)
		}
		gotForm = map[string]string{
			"action":            r.PostForm.Get("action"),
			"archetype":         r.PostForm.Get("archetype"),
			"auth_method":       r.PostForm.Get("auth_method"),
			"request_user_info": r.PostForm.Get("request_user_info"),
		}
		_, _ = w.Write([]byte(`{"device_code":"dc-1","user_code":"UC-1","verification_uri":"https://accounts.example/verify","verification_uri_complete":"https://accounts.example/verify?code=UC-1","interval":7,"expires_in":120}`))
	}))
	defer server.Close()

	client := NewRegistrationClient(server.Client())
	client.AccountsURL = server.URL
	begin, err := client.Begin(context.Background(), "PersonalAgent")
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	want := map[string]string{
		"action":            "begin",
		"archetype":         "PersonalAgent",
		"auth_method":       "client_secret",
		"request_user_info": "open_id",
	}
	for key, value := range want {
		if gotForm[key] != value {
			t.Errorf("begin form %s = %q, want %q", key, gotForm[key], value)
		}
	}
	if begin.DeviceCode != "dc-1" || begin.UserCode != "UC-1" || begin.Interval != 7 || begin.ExpiresIn != 120 {
		t.Fatalf("Begin returned %+v", begin)
	}
	if !strings.Contains(begin.VerificationURIComplete, "UC-1") {
		t.Fatalf("verification link = %q", begin.VerificationURIComplete)
	}
}

func TestBeginRejectsIncompleteAnswers(t *testing.T) {
	bodies := map[string]string{
		"no device code": `{"user_code":"UC","verification_uri_complete":"https://example/verify"}`,
		"no user code":   `{"device_code":"dc","verification_uri_complete":"https://example/verify"}`,
		"no link":        `{"device_code":"dc","user_code":"UC"}`,
		"unreadable":     `{`,
	}
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client := NewRegistrationClient(server.Client())
			client.AccountsURL = server.URL
			if _, err := client.Begin(context.Background(), "PersonalAgent"); err == nil {
				t.Fatalf("Begin accepted %s", body)
			}
		})
	}

	client := NewRegistrationClient(nil)
	if _, err := client.Begin(context.Background(), "  "); err == nil {
		t.Fatal("Begin accepted an empty template")
	}
}

func TestBeginSurfacesThePlatformErrorVerbatim(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_archetype","error_description":"unknown template PersonalAgentX"}`))
	}))
	defer server.Close()

	client := NewRegistrationClient(server.Client())
	client.AccountsURL = server.URL
	_, err := client.Begin(context.Background(), "PersonalAgentX")
	if err == nil {
		t.Fatal("Begin accepted an unknown template")
	}
	var registrationErr *RegistrationError
	if !errors.As(err, &registrationErr) {
		t.Fatalf("error = %v, want a RegistrationError", err)
	}
	if registrationErr.Code != "invalid_archetype" || !strings.Contains(registrationErr.Description, "unknown template") {
		t.Fatalf("error = %+v, want the platform code and description", registrationErr)
	}
}

func TestPollClassifiesPlatformAnswers(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantStatus PollStatus
		wantCode   string
		wantCreds  bool
		wantErr    bool
	}{
		{name: "pending", status: 400, body: `{"error":"authorization_pending"}`, wantStatus: PollPending},
		{name: "slow down", status: 400, body: `{"error":"slow_down"}`, wantStatus: PollSlowDown},
		{name: "denied", status: 400, body: `{"error":"access_denied","error_description":"user said no"}`, wantCode: "access_denied", wantErr: true},
		{name: "expired", status: 400, body: `{"error":"expired_token"}`, wantCode: "expired_token", wantErr: true},
		{name: "unknown error", status: 400, body: `{"error":"server_error","error_description":"boom"}`, wantCode: "server_error", wantErr: true},
		{name: "success", status: 200, body: `{"client_id":"cli_test","client_secret":"secret-value","user_info":{"open_id":"ou_scan","tenant_brand":"feishu"}}`, wantStatus: PollSucceeded, wantCreds: true},
		{name: "not decided", status: 200, body: `{}`, wantStatus: PollPending},
		{name: "half pair", status: 200, body: `{"client_id":"cli_test"}`, wantErr: true},
		{name: "unreadable", status: 200, body: `{`, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					t.Errorf("parse poll form: %v", err)
				}
				if r.PostForm.Get("action") != "poll" || r.PostForm.Get("device_code") != "dc-1" {
					t.Errorf("poll form = %v", r.PostForm)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			client := NewRegistrationClient(server.Client())
			client.AccountsURL = server.URL
			credentials, status, err := client.Poll(context.Background(), "dc-1")
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Poll accepted %s", tc.body)
				}
				if tc.wantCode != "" {
					var registrationErr *RegistrationError
					if !errors.As(err, &registrationErr) || registrationErr.Code != tc.wantCode {
						t.Fatalf("Poll error = %v, want code %q", err, tc.wantCode)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Poll: %v", err)
			}
			if status != tc.wantStatus {
				t.Fatalf("Poll status = %q, want %q", status, tc.wantStatus)
			}
			if tc.wantCreds {
				if credentials.AppID != "cli_test" || credentials.AppSecret != "secret-value" || credentials.UserOpenID != "ou_scan" {
					t.Fatalf("Poll credentials = %+v", credentials)
				}
			}
		})
	}
}

func TestWaitHonorsIntervalSlowDownAndExpiry(t *testing.T) {
	t.Run("success after slow_down", func(t *testing.T) {
		var polls int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			polls++
			switch polls {
			case 1:
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
			case 2:
				_, _ = w.Write([]byte(`{"error":"slow_down"}`))
			default:
				_, _ = w.Write([]byte(`{"client_id":"cli_ok","client_secret":"secret"}`))
			}
		}))
		defer server.Close()

		now := time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)
		var sleeps []time.Duration
		client := NewRegistrationClient(server.Client())
		client.AccountsURL = server.URL
		client.Clock = func() time.Time { return now }
		client.Sleep = func(ctx context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			now = now.Add(d)
			return nil
		}

		credentials, err := client.Wait(context.Background(), "dc", 5*time.Second, time.Minute, nil)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if credentials.AppID != "cli_ok" {
			t.Fatalf("Wait returned %+v", credentials)
		}
		// authorization_pending waits the server interval; slow_down adds the
		// RFC 8628 five seconds before the next poll.
		want := []time.Duration{5 * time.Second, 10 * time.Second}
		if len(sleeps) != len(want) {
			t.Fatalf("sleeps = %v, want %v", sleeps, want)
		}
		for i := range want {
			if sleeps[i] != want[i] {
				t.Fatalf("sleeps = %v, want %v", sleeps, want)
			}
		}
	})

	t.Run("expires within expires_in", func(t *testing.T) {
		var polls int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			polls++
			_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
		}))
		defer server.Close()

		now := time.Date(2026, 11, 19, 10, 0, 0, 0, time.UTC)
		start := now
		var sleeps []time.Duration
		client := NewRegistrationClient(server.Client())
		client.AccountsURL = server.URL
		client.Clock = func() time.Time { return now }
		client.Sleep = func(ctx context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			now = now.Add(d)
			return nil
		}

		_, err := client.Wait(context.Background(), "dc", 5*time.Second, 12*time.Second, nil)
		if !errors.Is(err, ErrAuthorizationExpired) {
			t.Fatalf("Wait error = %v, want expiry", err)
		}
		if elapsed := now.Sub(start); elapsed != 12*time.Second {
			t.Fatalf("Wait elapsed = %s, want 12s", elapsed)
		}
		if len(sleeps) != 3 || sleeps[0] != 5*time.Second || sleeps[1] != 5*time.Second || sleeps[2] != 2*time.Second {
			t.Fatalf("sleeps = %v, want [5s 5s 2s]", sleeps)
		}
		if polls != 3 {
			t.Fatalf("polls = %d, want 3: no poll may start at the deadline", polls)
		}
	})
}

func TestPollSwitchesOnceToLarkAccountsHost(t *testing.T) {
	feishu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"error":"authorization_pending","user_info":{"tenant_brand":"lark"}}`))
	}))
	defer feishu.Close()

	var larkPolls int
	lark := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		larkPolls++
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse lark poll form: %v", err)
		}
		if r.PostForm.Get("device_code") != "dc" {
			t.Errorf("lark poll form = %v", r.PostForm)
		}
		_, _ = w.Write([]byte(`{"client_id":"cli_lark","client_secret":"secret"}`))
	}))
	defer lark.Close()

	var sleeps []time.Duration
	client := NewRegistrationClient(feishu.Client())
	client.AccountsURL = feishu.URL
	client.LarkAccountsURL = lark.URL
	client.Sleep = func(ctx context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}

	credentials, err := client.Wait(context.Background(), "dc", 5*time.Second, time.Minute, nil)
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if credentials.AppID != "cli_lark" {
		t.Fatalf("Wait returned %+v", credentials)
	}
	if larkPolls != 1 {
		t.Fatalf("lark host polls = %d, want 1", larkPolls)
	}
	if len(sleeps) != 0 {
		t.Fatalf("domain switch slept %v, want an immediate poll", sleeps)
	}
}
