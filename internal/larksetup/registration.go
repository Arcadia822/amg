// Package larksetup implements the two platform steps of Feishu's one-click app
// creation that do not belong to the AMG gateway: the OAuth 2.0 Device
// Authorization Grant (RFC 8628) that turns a scanned confirmation link into an
// App ID and secret, and the credential check that resolves the App's own bot
// open id.
//
// The package owns no CLI state and never writes a credential. It keeps the
// one-time secret in memory only, and every error it returns is written so that
// the secret cannot appear in a message, a log line or a shell transcript.
package larksetup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// DefaultAccountsURL is the Feishu accounts host. Lark-brand tenants answer
	// on DefaultLarkAccountsURL instead; the device flow switches there once the
	// platform reports the tenant brand.
	DefaultAccountsURL     = "https://accounts.feishu.cn"
	DefaultLarkAccountsURL = "https://accounts.larksuite.com"
	// DefaultOpenAPIURL is the open platform host used for the credential check.
	DefaultOpenAPIURL = "https://open.feishu.cn"

	registrationPath = "/oauth/v1/app/registration"

	defaultInterval  = 5 * time.Second
	defaultExpiresIn = 10 * time.Minute
	// slowDownIncrement is the RFC 8628 "increase your interval by 5 seconds"
	// step. The platform does not send a new interval with slow_down.
	slowDownIncrement = 5 * time.Second

	maxResponseBytes = 1 << 20
)

// RegistrationError is one terminal or transient answer from the registration
// endpoint. Code is the platform's own OAuth error code (access_denied,
// expired_token, slow_down, authorization_pending, or an unrecognized value).
type RegistrationError struct {
	Code        string
	Description string
}

func (e *RegistrationError) Error() string {
	if e.Description == "" {
		return fmt.Sprintf("app registration failed: %s", e.Code)
	}
	return fmt.Sprintf("app registration failed: %s: %s", e.Code, e.Description)
}

// ErrAuthorizationExpired is returned when the device code expires locally
// before the platform reports it. It carries the same code the platform uses so
// callers can treat both expiry paths alike.
var ErrAuthorizationExpired = &RegistrationError{
	Code:        "expired_token",
	Description: "the confirmation link expired before it was authorized",
}

// BeginResult is the answer to action=begin. The verification URI is shown to
// the human; the device code is only a short-lived polling handle.
type BeginResult struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int    `json:"expires_in"`
	Interval                int    `json:"interval"`
}

// Credentials is a completed authorization. AppSecret is the one-time secret
// the platform returns exactly once; the caller must store it and must not
// print it.
type Credentials struct {
	AppID       string
	AppSecret   string
	UserOpenID  string
	TenantBrand string
}

// PollStatus classifies a successful HTTP exchange with the polling action.
type PollStatus string

const (
	PollPending        PollStatus = "authorization_pending"
	PollSlowDown       PollStatus = "slow_down"
	PollSucceeded      PollStatus = "succeeded"
	PollDomainSwitched PollStatus = "domain_switched"
)

// RegistrationClient drives one registration flow. It is not safe for
// concurrent Poll calls: the domain switch is flow state, and one CLI process
// owns exactly one flow.
type RegistrationClient struct {
	HTTP *http.Client

	AccountsURL     string
	LarkAccountsURL string

	// Clock and Sleep are injectable so tests can prove interval, backoff and
	// expiry without waiting minutes. Production leaves them nil.
	Clock func() time.Time
	Sleep func(context.Context, time.Duration) error

	switched bool
}

// NewRegistrationClient returns a client with the documented defaults.
func NewRegistrationClient(httpClient *http.Client) *RegistrationClient {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &RegistrationClient{
		HTTP:            httpClient,
		AccountsURL:     DefaultAccountsURL,
		LarkAccountsURL: DefaultLarkAccountsURL,
	}
}

func (c *RegistrationClient) now() time.Time {
	if c.Clock != nil {
		return c.Clock()
	}
	return time.Now()
}

func (c *RegistrationClient) sleep(ctx context.Context, d time.Duration) error {
	if c.Sleep != nil {
		return c.Sleep(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *RegistrationClient) accountsURL() string {
	base := strings.TrimSpace(c.AccountsURL)
	if base == "" {
		base = DefaultAccountsURL
	}
	return strings.TrimRight(base, "/") + registrationPath
}

// Begin asks the platform for a confirmation link and a device code. The
// template ("archetype") selects the pre-filled app template.
func (c *RegistrationClient) Begin(ctx context.Context, template string) (BeginResult, error) {
	template = strings.TrimSpace(template)
	if template == "" {
		return BeginResult{}, errors.New("a template is required: the platform needs an archetype to pre-fill the app")
	}
	form := url.Values{
		"action":            {"begin"},
		"archetype":         {template},
		"auth_method":       {"client_secret"},
		"request_user_info": {"open_id"},
	}
	body, status, err := c.post(ctx, c.accountsURL(), form)
	if err != nil {
		return BeginResult{}, err
	}

	var answer struct {
		BeginResult
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return BeginResult{}, fmt.Errorf("registration endpoint answered status %d with an unreadable body", status)
	}
	// An unknown template or a refused request is reported verbatim: setup must
	// never retry with a different archetype and pretend the caller asked for it.
	if answer.Error != "" {
		return BeginResult{}, &RegistrationError{Code: answer.Error, Description: strings.TrimSpace(answer.ErrorDescription)}
	}
	begin := answer.BeginResult
	// interval and expires_in are advisory: the SDK defaults them when the
	// platform omits them. The link and the device code are not.
	if strings.TrimSpace(begin.DeviceCode) == "" {
		return BeginResult{}, errors.New("registration endpoint returned no device code")
	}
	if strings.TrimSpace(begin.UserCode) == "" {
		return BeginResult{}, errors.New("registration endpoint returned no user code")
	}
	if strings.TrimSpace(begin.VerificationURIComplete) == "" {
		return BeginResult{}, errors.New("registration endpoint returned no verification link")
	}
	if begin.Interval <= 0 {
		begin.Interval = int(defaultInterval / time.Second)
	}
	if begin.ExpiresIn <= 0 {
		begin.ExpiresIn = int(defaultExpiresIn / time.Second)
	}
	if status >= 300 {
		return BeginResult{}, fmt.Errorf("registration endpoint refused the request with status %d", status)
	}
	return begin, nil
}

type pollResponse struct {
	ClientID         string `json:"client_id"`
	ClientSecret     string `json:"client_secret"`
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
	UserInfo         struct {
		OpenID      string `json:"open_id"`
		TenantBrand string `json:"tenant_brand"`
	} `json:"user_info"`
}

// Poll performs one action=poll exchange. A pending or slow_down answer is
// returned as a status, not an error; a refusal is returned as *RegistrationError.
func (c *RegistrationClient) Poll(ctx context.Context, deviceCode string) (Credentials, PollStatus, error) {
	deviceCode = strings.TrimSpace(deviceCode)
	if deviceCode == "" {
		return Credentials{}, "", errors.New("a device code is required to continue the registration")
	}
	body, status, err := c.post(ctx, c.accountsURL(), url.Values{
		"action":      {"poll"},
		"device_code": {deviceCode},
	})
	if err != nil {
		return Credentials{}, "", err
	}

	var answer pollResponse
	if err := json.Unmarshal(body, &answer); err != nil {
		return Credentials{}, "", fmt.Errorf("registration endpoint answered status %d with an unreadable body", status)
	}

	// A Lark-brand tenant is served by accounts.larksuite.com. The device code
	// survives the hop, and the official clients switch exactly once.
	if strings.EqualFold(answer.UserInfo.TenantBrand, "lark") && !c.switched && strings.TrimSpace(c.LarkAccountsURL) != "" {
		c.AccountsURL = c.LarkAccountsURL
		c.switched = true
		return Credentials{}, PollDomainSwitched, nil
	}

	if answer.Error != "" {
		switch answer.Error {
		case "authorization_pending":
			return Credentials{}, PollPending, nil
		case "slow_down":
			return Credentials{}, PollSlowDown, nil
		default:
			return Credentials{}, "", &RegistrationError{Code: answer.Error, Description: strings.TrimSpace(answer.ErrorDescription)}
		}
	}

	appID := strings.TrimSpace(answer.ClientID)
	secret := strings.TrimSpace(answer.ClientSecret)
	if appID == "" && secret == "" {
		// No decision yet and no error: the platform has not finished writing
		// the app. Treat it as pending rather than inventing a failure.
		return Credentials{}, PollPending, nil
	}
	if appID == "" || secret == "" {
		// A single half is never a credential. Refuse instead of polling on: a
		// caller that stored the half would hold an unusable app.
		return Credentials{}, "", errors.New("registration endpoint returned an incomplete credential pair")
	}
	if status >= 300 {
		return Credentials{}, "", fmt.Errorf("registration endpoint refused the poll with status %d", status)
	}
	return Credentials{
		AppID:       appID,
		AppSecret:   secret,
		UserOpenID:  strings.TrimSpace(answer.UserInfo.OpenID),
		TenantBrand: strings.ToLower(strings.TrimSpace(answer.UserInfo.TenantBrand)),
	}, PollSucceeded, nil
}

// Wait polls until the human authorizes, the platform refuses, or the device
// code expires. interval is the platform's suggested gap; slow_down adds five
// seconds to every later gap. No poll starts at or after the expires_in
// deadline, so a flow never outlives the code it was given.
func (c *RegistrationClient) Wait(ctx context.Context, deviceCode string, interval, expiresIn time.Duration, onStatus func(PollStatus, time.Duration)) (Credentials, error) {
	if interval <= 0 {
		interval = defaultInterval
	}
	if expiresIn <= 0 {
		expiresIn = defaultExpiresIn
	}
	deadline := c.now().Add(expiresIn)

	for {
		if !c.now().Before(deadline) {
			return Credentials{}, ErrAuthorizationExpired
		}
		credentials, status, err := c.Poll(ctx, deviceCode)
		if err != nil {
			return Credentials{}, err
		}
		switch status {
		case PollSucceeded:
			return credentials, nil
		case PollDomainSwitched:
			// The code moved to the tenant's own accounts host; ask there now.
			if onStatus != nil {
				onStatus(status, 0)
			}
			continue
		case PollSlowDown:
			interval += slowDownIncrement
		}
		if onStatus != nil {
			onStatus(status, interval)
		}

		remaining := deadline.Sub(c.now())
		wait := interval
		if wait > remaining {
			wait = remaining
		}
		if wait <= 0 {
			return Credentials{}, ErrAuthorizationExpired
		}
		if err := c.sleep(ctx, wait); err != nil {
			return Credentials{}, err
		}
	}
}

// post sends one form-encoded registration request. RFC 8628 answers pending
// and slow_down with HTTP 400, so the body is read for both success and error
// statuses and only a status without a readable body becomes an error here.
func (c *RegistrationClient) post(ctx context.Context, endpoint string, form url.Values) ([]byte, int, error) {
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewBufferString(form.Encode()))
	if err != nil {
		return nil, 0, fmt.Errorf("build registration request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("registration endpoint unreachable: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read registration answer: %w", err)
	}
	if resp.StatusCode >= 300 && len(bytes.TrimSpace(body)) == 0 {
		return nil, resp.StatusCode, fmt.Errorf("registration endpoint answered status %d", resp.StatusCode)
	}
	return body, resp.StatusCode, nil
}
