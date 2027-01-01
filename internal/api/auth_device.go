package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/pkg/model"
)

const (
	oauthDeviceCodeGrantType    = "urn:ietf:params:oauth:grant-type:device_code"
	oauthDeviceRateLimitPerIP   = 10
	oauthDeviceRateLimitGlobal  = 60
	oauthDeviceRateLimitWindow  = time.Minute
	oauthTokenTouchThrottle     = 60 * time.Second
	oauthTooManyPendingRetrySec = 30
	oauthDeviceScopeClient      = "client"
	oauthDeviceScopeAdmin       = "admin"
	oauthRealmHeader            = `Bearer realm="amg"`
)

type oauthPrincipalContextKey struct{}

// oauthPrincipal holds the verified identity derived by oauthAuthMiddleware.
type oauthPrincipal struct {
	Authenticated bool
	Loopback      bool
	TokenID       string
	Scopes        []string
	Static        bool
}

func (p oauthPrincipal) HasScope(scope string) bool {
	for _, s := range p.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

func (p oauthPrincipal) IsManagement() bool {
	return p.Loopback || p.HasScope(oauthDeviceScopeAdmin)
}

func oauthPrincipalFrom(ctx context.Context) oauthPrincipal {
	if ctx == nil {
		return oauthPrincipal{}
	}
	p, _ := ctx.Value(oauthPrincipalContextKey{}).(oauthPrincipal)
	return p
}

func withOAuthPrincipal(ctx context.Context, p oauthPrincipal) context.Context {
	return context.WithValue(ctx, oauthPrincipalContextKey{}, p)
}

// WithAuthMode configures the Hub authentication mode ("none" or "device_oauth").
func WithAuthMode(mode string) ServerOption {
	return func(s *Server) {
		s.AuthMode = strings.TrimSpace(mode)
	}
}

// WithStaticAuthToken configures an optional static admin bearer token.
// Only its SHA-256 hex digest is retained in memory.
func WithStaticAuthToken(token string) ServerOption {
	return func(s *Server) {
		trimmed := strings.TrimSpace(token)
		if trimmed == "" {
			s.staticAuthTokenHash = ""
			return
		}
		sum := sha256.Sum256([]byte(trimmed))
		s.staticAuthTokenHash = hex.EncodeToString(sum[:])
	}
}

func (s *Server) authMode() string {
	if s.AuthMode == "" {
		return model.AuthModeNone
	}
	return s.AuthMode
}

func (s *Server) oauthNow() time.Time {
	if s.oauthClock != nil {
		return s.oauthClock().UTC()
	}
	return time.Now().UTC()
}

func (s *Server) matchesStaticAuthToken(raw string) bool {
	if s.staticAuthTokenHash == "" || raw == "" {
		return false
	}
	sum := sha256.Sum256([]byte(raw))
	candidate := hex.EncodeToString(sum[:])
	return subtle.ConstantTimeCompare([]byte(s.staticAuthTokenHash), []byte(candidate)) == 1
}

// isLoopbackManagement enforces a 3-way anti-spoofing loopback boundary:
//  1. net.SplitHostPort(r.RemoteAddr) parses to a loopback IP.
//  2. No proxy forwarding headers (X-Forwarded-For, Forwarded, X-Real-Ip, Tailscale-User-Login).
//  3. r.Host host-part is localhost, 127.0.0.1, or ::1.
func isLoopbackManagement(r *http.Request) bool {
	remoteHost, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(strings.TrimSpace(remoteHost))
	if ip == nil || !ip.IsLoopback() {
		return false
	}
	for _, hdr := range []string{"X-Forwarded-For", "Forwarded", "X-Real-Ip", "Tailscale-User-Login"} {
		if len(r.Header.Values(hdr)) > 0 {
			return false
		}
	}
	reqHost, _, ok := splitHostPortRaw(strings.TrimSpace(r.Host))
	if !ok || !isLoopbackHost(reqHost) {
		return false
	}
	return true
}

func isOAuthExemptRoute(r *http.Request) bool {
	p := path.Clean(r.URL.Path)
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return p == "/health" || p == "/api/v1/hello" || p == "/auth/device"
	case http.MethodPost:
		return p == "/webhook" || p == "/api/v1/auth/device/code" || p == "/api/v1/auth/device/token"
	default:
		return false
	}
}

func extractBearerToken(header string) (token string, present bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return "", false
	}
	if len(trimmed) < 7 || !strings.EqualFold(trimmed[:7], "bearer ") {
		return "", true
	}
	return strings.TrimSpace(trimmed[7:]), true
}

func writeUnauthorized(w http.ResponseWriter, r *http.Request, msg string) {
	w.Header().Set("WWW-Authenticate", oauthRealmHeader)
	w.Header().Set("Cache-Control", "no-store")
	replyErrorWithStatus(w, r, http.StatusUnauthorized, "unauthorized", false, "Authenticate with a valid bearer token or run from loopback.", errors.New(msg))
}

func (s *Server) oauthAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.authMode() != model.AuthModeDeviceOAuth {
			next.ServeHTTP(w, r)
			return
		}
		loopback := isLoopbackManagement(r)
		if isOAuthExemptRoute(r) {
			next.ServeHTTP(w, r.WithContext(withOAuthPrincipal(r.Context(), oauthPrincipal{
				Loopback: loopback,
			})))
			return
		}

		rawToken, authPresent := extractBearerToken(r.Header.Get("Authorization"))
		if authPresent {
			if rawToken == "" {
				writeUnauthorized(w, r, "invalid or missing bearer token")
				return
			}
			if s.matchesStaticAuthToken(rawToken) {
				next.ServeHTTP(w, r.WithContext(withOAuthPrincipal(r.Context(), oauthPrincipal{
					Authenticated: true,
					Loopback:      false,
					TokenID:       "static-admin",
					Scopes:        []string{oauthDeviceScopeClient, oauthDeviceScopeAdmin},
					Static:        true,
				})))
				return
			}
			tok, err := s.Core.VerifyOAuthClientToken(r.Context(), rawToken)
			if err != nil {
				if errors.Is(err, core.ErrClosed) {
					replyErrorWithStatus(w, r, http.StatusServiceUnavailable, "service_unavailable", true, "Retry after the gateway finishes starting.", err)
					return
				}
				writeUnauthorized(w, r, "invalid or revoked bearer token")
				return
			}
			s.touchOAuthTokenAsync(tok.ID)
			next.ServeHTTP(w, r.WithContext(withOAuthPrincipal(r.Context(), oauthPrincipal{
				Authenticated: true,
				Loopback:      false,
				TokenID:       tok.ID,
				Scopes:        tok.Scopes,
			})))
			return
		}

		if loopback {
			next.ServeHTTP(w, r.WithContext(withOAuthPrincipal(r.Context(), oauthPrincipal{
				Authenticated: true,
				Loopback:      true,
				Scopes:        []string{oauthDeviceScopeClient, oauthDeviceScopeAdmin},
			})))
			return
		}

		writeUnauthorized(w, r, "authentication required")
	})
}

func (s *Server) touchOAuthTokenAsync(tokenID string) {
	if tokenID == "" || s.Core == nil {
		return
	}
	now := s.oauthNow()
	s.oauthTouchMu.Lock()
	if s.oauthLastTouch == nil {
		s.oauthLastTouch = make(map[string]time.Time)
	}
	if last, ok := s.oauthLastTouch[tokenID]; ok && now.Sub(last) < oauthTokenTouchThrottle {
		s.oauthTouchMu.Unlock()
		return
	}
	s.oauthLastTouch[tokenID] = now
	s.oauthTouchMu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Core.TouchOAuthClientTokenLastUsed(ctx, tokenID, now)
	}()
}

func (s *Server) requireOAuthManagement(w http.ResponseWriter, r *http.Request) bool {
	if s.authMode() != model.AuthModeDeviceOAuth {
		return true
	}
	if oauthPrincipalFrom(r.Context()).IsManagement() {
		return true
	}
	replyErrorWithStatus(w, r, http.StatusForbidden, "forbidden", false, "Use loopback management access or an admin-scoped bearer token.", model.ErrForbidden)
	return false
}

// oauthDeviceRateLimiter enforces per-IP and global sliding-window caps on
// unauthenticated device code issuance requests.
type oauthDeviceRateLimiter struct {
	mu      sync.Mutex
	perIP   int
	global  int
	window  time.Duration
	globalT []time.Time
	ipT     map[string][]time.Time
}

func newOAuthDeviceRateLimiter(perIP, global int, window time.Duration) *oauthDeviceRateLimiter {
	return &oauthDeviceRateLimiter{
		perIP:  perIP,
		global: global,
		window: window,
		ipT:    make(map[string][]time.Time),
	}
}

func (l *oauthDeviceRateLimiter) allow(ip string, now time.Time) (allowed bool, retryAfterSec int) {
	l.mu.Lock()
	defer l.mu.Unlock()

	cutoff := now.Add(-l.window)
	l.globalT = pruneTimestamps(l.globalT, cutoff)
	if len(l.globalT) >= l.global {
		return false, retryAfterSeconds(l.globalT[0], l.window, now)
	}

	// Prune stale IP buckets opportunistically so memory stays bounded.
	if len(l.ipT) > 512 {
		for k, ts := range l.ipT {
			pruned := pruneTimestamps(ts, cutoff)
			if len(pruned) == 0 {
				delete(l.ipT, k)
			} else {
				l.ipT[k] = pruned
			}
		}
	}

	ipEntries := pruneTimestamps(l.ipT[ip], cutoff)
	if len(ipEntries) >= l.perIP {
		l.ipT[ip] = ipEntries
		return false, retryAfterSeconds(ipEntries[0], l.window, now)
	}

	ipEntries = append(ipEntries, now)
	l.ipT[ip] = ipEntries
	l.globalT = append(l.globalT, now)
	return true, 0
}

func pruneTimestamps(ts []time.Time, cutoff time.Time) []time.Time {
	keep := 0
	for keep < len(ts) && !ts[keep].After(cutoff) {
		keep++
	}
	if keep == 0 {
		return ts
	}
	if keep == len(ts) {
		return ts[:0]
	}
	copy(ts, ts[keep:])
	return ts[:len(ts)-keep]
}

func retryAfterSeconds(oldest time.Time, window time.Duration, now time.Time) int {
	remaining := oldest.Add(window).Sub(now)
	if remaining <= 0 {
		return 1
	}
	secs := int((remaining + time.Second - 1) / time.Second)
	if secs < 1 {
		return 1
	}
	return secs
}

func clientIPFromRemoteAddr(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil && strings.TrimSpace(host) != "" {
		return strings.TrimSpace(host)
	}
	return strings.TrimSpace(remoteAddr)
}

func (s *Server) registerOAuthRoutes() {
	s.mux.HandleFunc("POST /api/v1/auth/device/code", s.handleOAuthDeviceCode)
	s.mux.HandleFunc("POST /api/v1/auth/device/token", s.handleOAuthDeviceToken)
	s.mux.HandleFunc("GET /api/v1/auth/device/pending", s.handleOAuthDevicePending)
	s.mux.HandleFunc("POST /api/v1/auth/device/approve", s.handleOAuthDeviceApprove)
	s.mux.HandleFunc("POST /api/v1/auth/device/deny", s.handleOAuthDeviceDeny)
	s.mux.HandleFunc("GET /api/v1/auth/tokens", s.handleOAuthTokensList)
	s.mux.HandleFunc("DELETE /api/v1/auth/tokens/{id}", s.handleOAuthTokensRevoke)
	s.mux.HandleFunc("GET /auth/device", s.handleOAuthDevicePage)
}

type oauthDeviceCodeRequest struct {
	DeviceName string   `json:"device_name"`
	ClientName string   `json:"client_name"`
	Scope      string   `json:"scope"`
	Scopes     []string `json:"scopes"`
	ExpiresIn  int      `json:"expires_in"`
	Interval   int      `json:"interval"`
}

type oauthDeviceCodeResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete"`
	ExpiresIn               int    `json:"expires_in"`
	Interval                int    `json:"interval"`
}

type oauthErrorResponse struct {
	Error            string      `json:"error"`
	ErrorDescription string      `json:"error_description"`
	Interval         int         `json:"interval,omitempty"`
	ErrorDetail      ErrorDetail `json:"error_detail"`
}

type oauthTokenResponse struct {
	AccessToken string `json:"access_token"`
	TokenType   string `json:"token_type"`
	TokenID     string `json:"token_id"`
	DeviceName  string `json:"device_name"`
	Scope       string `json:"scope"`
}

func writeOAuthError(w http.ResponseWriter, r *http.Request, status int, rfcCode, desc string, retryable bool, interval int, hint string) {
	w.Header().Set("Cache-Control", "no-store")
	payload := oauthErrorResponse{
		Error:            rfcCode,
		ErrorDescription: desc,
		Interval:         interval,
		ErrorDetail: ErrorDetail{
			Code:      rfcCode,
			Message:   desc,
			Retryable: retryable,
			Hint:      hint,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	writeJSONBytes(w, r, status, raw)
}

func validatePinnedClientScopes(scopeStr string, scopes []string) error {
	for _, s := range strings.Fields(scopeStr) {
		if s != oauthDeviceScopeClient {
			return fmt.Errorf("scope %q is not permitted on unauthenticated device authorization; only %q is allowed", s, oauthDeviceScopeClient)
		}
	}
	for _, raw := range scopes {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if s != oauthDeviceScopeClient {
			return fmt.Errorf("scope %q is not permitted on unauthenticated device authorization; only %q is allowed", s, oauthDeviceScopeClient)
		}
	}
	return nil
}

func verificationURIsForRequest(r *http.Request, userCode string) (baseURI, completeURI string) {
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https") {
		scheme = "https"
	}
	host := strings.TrimSpace(r.Host)
	if host == "" {
		host = "127.0.0.1"
	}
	baseURI = scheme + "://" + host + "/auth/device"
	completeURI = baseURI + "?user_code=" + url.QueryEscape(userCode)
	return baseURI, completeURI
}

func (s *Server) handleOAuthDeviceCode(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if s.oauthLimiter != nil {
		if allowed, retryAfter := s.oauthLimiter.allow(clientIPFromRemoteAddr(r.RemoteAddr), s.oauthNow()); !allowed {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
			writeOAuthError(w, r, http.StatusTooManyRequests, "rate_limited", "too many device authorization requests", true, 0, "Wait before requesting another device code.")
			return
		}
	}

	var req oauthDeviceCodeRequest
	if requestHasBody(r) {
		if err := decode(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
			writeOAuthError(w, r, http.StatusBadRequest, "invalid_request", err.Error(), false, 0, "Send a valid JSON object.")
			return
		}
	}

	if err := validatePinnedClientScopes(req.Scope, req.Scopes); err != nil {
		writeOAuthError(w, r, http.StatusBadRequest, "invalid_request", err.Error(), false, 0, "Omit scope or request only \"client\".")
		return
	}

	issue, err := s.Core.CreateOAuthDeviceCode(r.Context(), model.OAuthDeviceCodeCreateRequest{
		DeviceName: req.DeviceName,
		ClientName: req.ClientName,
		Scopes:     []string{oauthDeviceScopeClient},
		ExpiresIn:  req.ExpiresIn,
		Interval:   req.Interval,
	})
	if err != nil {
		if errors.Is(err, model.ErrOAuthTooManyPending) {
			w.Header().Set("Retry-After", strconv.Itoa(oauthTooManyPendingRetrySec))
			writeOAuthError(w, r, http.StatusTooManyRequests, "too_many_pending", err.Error(), true, 0, "Approve, deny, or wait for pending device codes to expire.")
			return
		}
		reply(w, r, nil, err)
		return
	}

	verificationURI, verificationURIComplete := verificationURIsForRequest(r, issue.UserCode)
	reply(w, r, oauthDeviceCodeResponse{
		DeviceCode:              issue.DeviceCode,
		UserCode:                issue.UserCode,
		VerificationURI:         verificationURI,
		VerificationURIComplete: verificationURIComplete,
		ExpiresIn:               issue.ExpiresIn,
		Interval:                issue.Interval,
	}, nil)
}

func (s *Server) handleOAuthDeviceToken(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var req struct {
		GrantType  string `json:"grant_type"`
		DeviceCode string `json:"device_code"`
	}
	if err := decode(w, r, &req); err != nil {
		writeOAuthError(w, r, http.StatusBadRequest, "invalid_request", err.Error(), false, 0, "Send a valid JSON object containing device_code.")
		return
	}
	if gt := strings.TrimSpace(req.GrantType); gt != "" && gt != oauthDeviceCodeGrantType {
		writeOAuthError(w, r, http.StatusBadRequest, "invalid_request", "unsupported grant_type", false, 0, "Use "+oauthDeviceCodeGrantType+".")
		return
	}
	if strings.TrimSpace(req.DeviceCode) == "" {
		writeOAuthError(w, r, http.StatusBadRequest, "invalid_request", "device_code is required", false, 0, "Include the device_code returned by /api/v1/auth/device/code.")
		return
	}

	res, err := s.Core.ExchangeOAuthDeviceCode(r.Context(), req.DeviceCode)
	if err != nil {
		var slowDownErr *model.OAuthSlowDownError
		switch {
		case errors.As(err, &slowDownErr):
			writeOAuthError(w, r, http.StatusBadRequest, "slow_down", slowDownErr.Error(), true, slowDownErr.Interval, "Increase your polling interval.")
		case errors.Is(err, model.ErrOAuthAuthorizationPending):
			writeOAuthError(w, r, http.StatusBadRequest, "authorization_pending", "authorization is still pending user approval", true, 0, "Continue polling at the requested interval.")
		case errors.Is(err, model.ErrOAuthAccessDenied):
			writeOAuthError(w, r, http.StatusBadRequest, "access_denied", "authorization request was denied", false, 0, "Start a new device flow if access is still needed.")
		case errors.Is(err, model.ErrOAuthExpiredToken):
			writeOAuthError(w, r, http.StatusBadRequest, "expired_token", "device code has expired", false, 0, "Request a new device code.")
		case errors.Is(err, model.ErrOAuthInvalidGrant):
			writeOAuthError(w, r, http.StatusBadRequest, "invalid_grant", "device code is invalid or already consumed", false, 0, "Request a new device code.")
		default:
			reply(w, r, nil, err)
		}
		return
	}

	reply(w, r, oauthTokenResponse{
		AccessToken: res.AccessToken,
		TokenType:   res.TokenType,
		TokenID:     res.TokenID,
		DeviceName:  res.DeviceName,
		Scope:       strings.Join(res.Scopes, " "),
	}, nil)
}

func (s *Server) handleOAuthDevicePending(w http.ResponseWriter, r *http.Request) {
	if !s.requireOAuthManagement(w, r) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	codes, err := s.Core.ListPendingOAuthDeviceCodes(r.Context())
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	if codes == nil {
		codes = []model.OAuthDeviceCode{}
	}
	reply(w, r, map[string]any{"codes": codes}, nil)
}

func (s *Server) handleOAuthDeviceApprove(w http.ResponseWriter, r *http.Request) {
	if !s.requireOAuthManagement(w, r) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	var req struct {
		UserCode string `json:"user_code"`
		TokenID  string `json:"token_id"`
	}
	if err := decode(w, r, &req); err != nil {
		reply(w, r, nil, err)
		return
	}
	rec, err := s.Core.ApproveOAuthDeviceCode(r.Context(), req.UserCode, strings.TrimSpace(req.TokenID))
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			replyErrorWithStatus(w, r, http.StatusNotFound, "not_found", false, "Check the user code against /api/v1/auth/device/pending.", err)
			return
		}
		reply(w, r, nil, err)
		return
	}
	reply(w, r, rec, nil)
}

func (s *Server) handleOAuthDeviceDeny(w http.ResponseWriter, r *http.Request) {
	if !s.requireOAuthManagement(w, r) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	var req struct {
		UserCode string `json:"user_code"`
	}
	if err := decode(w, r, &req); err != nil {
		reply(w, r, nil, err)
		return
	}
	rec, err := s.Core.DenyOAuthDeviceCode(r.Context(), req.UserCode)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			replyErrorWithStatus(w, r, http.StatusNotFound, "not_found", false, "Check the user code against /api/v1/auth/device/pending.", err)
			return
		}
		reply(w, r, nil, err)
		return
	}
	reply(w, r, rec, nil)
}

func (s *Server) handleOAuthTokensList(w http.ResponseWriter, r *http.Request) {
	if !s.requireOAuthManagement(w, r) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	raw := strings.TrimSpace(r.URL.Query().Get("include_revoked"))
	includeRevoked := raw == "1" || strings.EqualFold(raw, "true")
	tokens, err := s.Core.ListOAuthClientTokens(r.Context(), includeRevoked)
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	if tokens == nil {
		tokens = []model.OAuthClientToken{}
	}
	reply(w, r, map[string]any{"tokens": tokens}, nil)
}

func (s *Server) handleOAuthTokensRevoke(w http.ResponseWriter, r *http.Request) {
	if !s.requireOAuthManagement(w, r) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	id := strings.TrimSpace(r.PathValue("id"))
	err := s.Core.RevokeOAuthClientToken(r.Context(), id)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			replyErrorWithStatus(w, r, http.StatusNotFound, "not_found", false, "Check the token ID in GET /api/v1/auth/tokens.", err)
			return
		}
		reply(w, r, nil, err)
		return
	}
	reply(w, r, map[string]any{"revoked": true, "id": id}, nil)
}

func generateCSPNonce() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b), nil
}

func (s *Server) handleOAuthDevicePage(w http.ResponseWriter, r *http.Request) {
	nonce, err := generateCSPNonce()
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy",
		"default-src 'none'; script-src 'nonce-"+nonce+"'; style-src 'nonce-"+nonce+"'; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
	w.WriteHeader(http.StatusOK)
	_ = oauthDevicePageTmpl.Execute(w, struct{ Nonce string }{Nonce: nonce})
}

var oauthDevicePageTmpl = template.Must(template.New("oauth_device").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AMG Device Authorization</title>
<style nonce="{{.Nonce}}">
:root{color-scheme:light dark;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
body{margin:0;padding:24px;display:flex;justify-content:center;background:#f5f6f8;color:#111827}
@media (prefers-color-scheme:dark){body{background:#0f172a;color:#e5e7eb}.card{background:#1e293b;border-color:#334155}.pending-item{border-color:#334155;background:#0f172a}input{background:#0f172a;color:#e5e7eb;border-color:#475569}}
.card{width:100%;max-width:460px;background:#fff;border:1px solid #d1d5db;border-radius:10px;padding:24px;box-sizing:border-box}
h1{margin:0 0 8px;font-size:1.25rem}
p.lead{margin:0 0 18px;font-size:0.9rem;opacity:0.8}
label{display:block;font-size:0.85rem;font-weight:600;margin:12px 0 4px}
input{width:100%;padding:9px 10px;font-size:0.95rem;border:1px solid #cbd5e1;border-radius:6px;box-sizing:border-box}
#user-code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;letter-spacing:0.08em;text-transform:uppercase}
.actions{display:flex;gap:10px;margin-top:18px}
button{flex:1;padding:10px 14px;border-radius:6px;border:1px solid transparent;font-weight:600;font-size:0.95rem;cursor:pointer}
button.primary{background:#111827;color:#fff}
button.danger{background:transparent;border-color:#dc2626;color:#dc2626}
button.link{flex:0;padding:4px 8px;font-size:0.8rem;background:transparent;border:1px solid #64748b;color:inherit}
button:disabled{opacity:0.5;cursor:not-allowed}
.status{margin-top:14px;padding:10px;border-radius:6px;font-size:0.88rem;display:none;white-space:pre-wrap}
.status.show{display:block}
.status.ok{background:#dcfce7;color:#14532d}
.status.err{background:#fee2e2;color:#7f1d1d}
.pending{margin-top:18px;border-top:1px solid #d1d5db;padding-top:12px}
.pending h2{margin:0 0 8px;font-size:0.9rem;opacity:0.85}
.pending-item{border:1px solid #e2e8f0;border-radius:6px;padding:10px;margin-bottom:8px;background:#f8fafc;font-size:0.84rem}
.pending-row{display:flex;justify-content:space-between;align-items:center;gap:8px}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}
.meta{margin-top:4px;opacity:0.8}
</style>
</head>
<body>
<main class="card">
  <h1>Authorize AMG Device</h1>
  <p class="lead">Confirm the user code shown by your CLI before granting client access.</p>

  <label for="user-code">User code</label>
  <input id="user-code" name="user_code" type="text" autocomplete="off" placeholder="XXXX-XXXX" maxlength="16">

  <label for="token-id">Token ID (optional readable slug)</label>
  <input id="token-id" name="token_id" type="text" autocomplete="off" placeholder="dev-laptop" maxlength="64">

  <div class="actions">
    <button id="approve-btn" class="primary" type="button">Approve</button>
    <button id="deny-btn" class="danger" type="button">Deny</button>
  </div>

  <div id="status" class="status" role="status" aria-live="polite"></div>

  <section class="pending">
    <h2>Pending requests</h2>
    <div id="pending-list"></div>
  </section>
</main>
<script nonce="{{.Nonce}}">
(function () {
  var codeInput = document.getElementById("user-code");
  var tokenIdInput = document.getElementById("token-id");
  var approveBtn = document.getElementById("approve-btn");
  var denyBtn = document.getElementById("deny-btn");
  var statusEl = document.getElementById("status");
  var pendingList = document.getElementById("pending-list");

  function normalizeCode(raw) {
    var compact = (raw || "").toUpperCase().replace(/[\s-]+/g, "");
    if (compact.length === 8) {
      return compact.slice(0, 4) + "-" + compact.slice(4);
    }
    return compact;
  }

  function showStatus(msg, isError) {
    statusEl.textContent = msg;
    statusEl.className = "status show " + (isError ? "err" : "ok");
  }

  function clearChildren(el) {
    while (el.firstChild) {
      el.removeChild(el.firstChild);
    }
  }

  function renderPending(codes) {
    clearChildren(pendingList);
    if (!codes || codes.length === 0) {
      var empty = document.createElement("p");
      empty.className = "meta";
      empty.textContent = "No pending device authorization requests.";
      pendingList.appendChild(empty);
      return;
    }
    var current = normalizeCode(codeInput.value);
    codes.forEach(function (item) {
      var box = document.createElement("div");
      box.className = "pending-item";

      var row = document.createElement("div");
      row.className = "pending-row";

      var codeEl = document.createElement("strong");
      codeEl.className = "mono";
      codeEl.textContent = item.user_code || "";
      row.appendChild(codeEl);

      var useBtn = document.createElement("button");
      useBtn.type = "button";
      useBtn.className = "link";
      useBtn.textContent = normalizeCode(item.user_code) === current ? "Selected" : "Select";
      useBtn.addEventListener("click", function () {
        codeInput.value = item.user_code || "";
        renderPending(codes);
      });
      row.appendChild(useBtn);
      box.appendChild(row);

      var meta = document.createElement("div");
      meta.className = "meta";
      var parts = [];
      if (item.device_name) parts.push("Device: " + item.device_name);
      if (item.client_name) parts.push("Client: " + item.client_name);
      if (Array.isArray(item.scopes) && item.scopes.length) parts.push("Scopes: " + item.scopes.join(" "));
      if (item.expires_at) parts.push("Expires: " + item.expires_at);
      meta.textContent = parts.join(" | ");
      box.appendChild(meta);

      pendingList.appendChild(box);
    });
  }

  function loadPending() {
    fetch("/api/v1/auth/device/pending", {
      method: "GET",
      credentials: "same-origin",
      headers: { "Accept": "application/json" }
    }).then(function (resp) {
      return resp.json().then(function (body) {
        if (!resp.ok) {
          var hint = body && body.error_detail && body.error_detail.hint ? " " + body.error_detail.hint : "";
          throw new Error((body && body.error) ? body.error + "." + hint : "Unable to load pending requests.");
        }
        renderPending(body.codes || []);
      });
    }).catch(function (err) {
      clearChildren(pendingList);
      var msg = document.createElement("p");
      msg.className = "meta";
      msg.textContent = err.message || "Unable to load pending requests. Approve locally on the Hub host with amg auth approve.";
      pendingList.appendChild(msg);
    });
  }

  function submitAction(endpoint, payload, okLabel) {
    approveBtn.disabled = true;
    denyBtn.disabled = true;
    fetch(endpoint, {
      method: "POST",
      credentials: "same-origin",
      headers: {
        "Content-Type": "application/json",
        "Accept": "application/json"
      },
      body: JSON.stringify(payload)
    }).then(function (resp) {
      return resp.json().then(function (body) {
        if (!resp.ok) {
          throw new Error((body && body.error) ? body.error : "Request failed (HTTP " + resp.status + ")");
        }
        var code = body && body.user_code ? body.user_code : payload.user_code;
        showStatus(okLabel + " " + code + ".", false);
        loadPending();
      });
    }).catch(function (err) {
      showStatus(err.message || "Request failed.", true);
    }).finally(function () {
      approveBtn.disabled = false;
      denyBtn.disabled = false;
    });
  }

  var params = new URLSearchParams(window.location.search);
  var prefill = params.get("user_code");
  if (prefill) {
    codeInput.value = normalizeCode(prefill);
  }

  approveBtn.addEventListener("click", function () {
    var code = normalizeCode(codeInput.value);
    if (!code) {
      showStatus("Enter a user code.", true);
      return;
    }
    var payload = { user_code: code };
    var tid = (tokenIdInput.value || "").trim();
    if (tid) {
      payload.token_id = tid;
    }
    submitAction("/api/v1/auth/device/approve", payload, "Approved");
  });

  denyBtn.addEventListener("click", function () {
    var code = normalizeCode(codeInput.value);
    if (!code) {
      showStatus("Enter a user code.", true);
      return;
    }
    submitAction("/api/v1/auth/device/deny", { user_code: code }, "Denied");
  });

  loadPending();
})();
</script>
</body>
</html>
`))
