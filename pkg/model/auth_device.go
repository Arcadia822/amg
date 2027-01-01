package model

import (
	"errors"
	"fmt"
	"time"
)

// Hub authentication modes reported by GET /api/v1/hello and enforced by the API server.
const (
	AuthModeNone        = "none"
	AuthModeDeviceOAuth = "device_oauth"
)

// OAuthDeviceStatus represents the lifecycle state of an RFC 8628 device authorization code.
type OAuthDeviceStatus string

const (
	OAuthDeviceStatusPending  OAuthDeviceStatus = "pending"
	OAuthDeviceStatusApproved OAuthDeviceStatus = "approved"
	OAuthDeviceStatusDenied   OAuthDeviceStatus = "denied"
	OAuthDeviceStatusExpired  OAuthDeviceStatus = "expired"
	OAuthDeviceStatusConsumed OAuthDeviceStatus = "consumed"
)

// RFC 8628 OAuth 2.0 Device Flow sentinel errors.
var (
	ErrOAuthAuthorizationPending = errors.New("authorization_pending")
	ErrOAuthSlowDown             = errors.New("slow_down")
	ErrOAuthAccessDenied         = errors.New("access_denied")
	ErrOAuthExpiredToken         = errors.New("expired_token")
	ErrOAuthInvalidGrant         = errors.New("invalid_grant")
	ErrOAuthTooManyPending       = errors.New("too_many_pending")
)

// OAuthSlowDownError wraps ErrOAuthSlowDown and reports the updated polling
// interval (in seconds) that the client must observe before retrying.
type OAuthSlowDownError struct {
	Interval int
}

func (e *OAuthSlowDownError) Error() string {
	return fmt.Sprintf("%s: poll interval increased to %ds", ErrOAuthSlowDown, e.Interval)
}

func (e *OAuthSlowDownError) Unwrap() error { return ErrOAuthSlowDown }

// OAuthDeviceCodeCreateRequest specifies caller metadata for creating a device authorization code.
type OAuthDeviceCodeCreateRequest struct {
	DeviceName string   `json:"device_name,omitempty"`
	ClientName string   `json:"client_name,omitempty"`
	Scopes     []string `json:"scopes,omitempty"`
	ExpiresIn  int      `json:"expires_in,omitempty"`
	Interval   int      `json:"interval,omitempty"`
}

// OAuthDeviceCode is the public metadata view of an RFC 8628 device authorization record.
// Secret hashes are intentionally omitted and never leave the storage layer.
type OAuthDeviceCode struct {
	ID               string            `json:"id"`
	UserCode         string            `json:"user_code"`
	DeviceName       string            `json:"device_name"`
	ClientName       string            `json:"client_name"`
	Scopes           []string          `json:"scopes"`
	Status           OAuthDeviceStatus `json:"status"`
	RequestedTokenID string            `json:"requested_token_id,omitempty"`
	IssuedTokenID    string            `json:"issued_token_id,omitempty"`
	Interval         int               `json:"interval"`
	LastPolledAt     *time.Time        `json:"last_polled_at,omitempty"`
	ApprovedAt       *time.Time        `json:"approved_at,omitempty"`
	DeniedAt         *time.Time        `json:"denied_at,omitempty"`
	ConsumedAt       *time.Time        `json:"consumed_at,omitempty"`
	ExpiresAt        time.Time         `json:"expires_at"`
	CreatedAt        time.Time         `json:"created_at"`
}

// OAuthDeviceCodeIssue is returned exactly once when a device authorization code is created.
// The plaintext DeviceCode is never stored and cannot be retrieved again.
type OAuthDeviceCodeIssue struct {
	ID         string    `json:"id"`
	DeviceCode string    `json:"device_code"`
	UserCode   string    `json:"user_code"`
	DeviceName string    `json:"device_name"`
	ClientName string    `json:"client_name"`
	Scopes     []string  `json:"scopes"`
	ExpiresIn  int       `json:"expires_in"`
	Interval   int       `json:"interval"`
	ExpiresAt  time.Time `json:"expires_at"`
	CreatedAt  time.Time `json:"created_at"`
}

// OAuthClientToken is the public metadata view of a persistent OAuth client token.
// Token hashes are intentionally omitted and never leave the storage layer.
type OAuthClientToken struct {
	ID         string     `json:"id"`
	DeviceName string     `json:"device_name"`
	ClientName string     `json:"client_name"`
	Scopes     []string   `json:"scopes"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
}

// HasScope reports whether the token carries the given scope.
func (t OAuthClientToken) HasScope(scope string) bool {
	for _, s := range t.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

// OAuthTokenExchangeResult is returned exactly once when an approved device code is
// exchanged for an access token. The plaintext AccessToken is never stored.
type OAuthTokenExchangeResult struct {
	AccessToken string   `json:"access_token"`
	TokenType   string   `json:"token_type"`
	TokenID     string   `json:"token_id"`
	DeviceName  string   `json:"device_name"`
	ClientName  string   `json:"client_name"`
	Scopes      []string `json:"scopes"`
}
