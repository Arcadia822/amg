package core

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func assertOnlyOAuthAlphabet(t *testing.T, userCode string) {
	t.Helper()
	if len(userCode) != 9 || userCode[4] != '-' {
		t.Fatalf("expected XXXX-XXXX user_code, got %q", userCode)
	}
	for i, r := range userCode {
		if i == 4 {
			continue
		}
		if !strings.ContainsRune(oauthUserCodeAlphabet, r) {
			t.Fatalf("user_code %q contains non-RFC8628 char %q", userCode, r)
		}
	}
}

func assertPlaintextAbsentFromDB(t *testing.T, svc *Service, secret string) {
	t.Helper()
	var count int
	err := svc.db.QueryRow(`
		SELECT
			(SELECT COUNT(*) FROM oauth_device_codes WHERE
				device_code_hash = ? OR
				instr(device_code_hash, ?) > 0 OR
				instr(user_code, ?) > 0 OR
				instr(device_name, ?) > 0 OR
				instr(client_name, ?) > 0 OR
				instr(requested_token_id, ?) > 0 OR
				instr(issued_token_id, ?) > 0)
			+
			(SELECT COUNT(*) FROM oauth_client_tokens WHERE
				token_hash = ? OR
				instr(token_hash, ?) > 0 OR
				instr(id, ?) > 0 OR
				instr(device_name, ?) > 0 OR
				instr(client_name, ?) > 0)
	`,
		secret, secret, secret, secret, secret, secret, secret,
		secret, secret, secret, secret, secret,
	).Scan(&count)
	if err != nil {
		t.Fatalf("query db for plaintext secret: %v", err)
	}
	if count != 0 {
		t.Fatalf("plaintext secret leaked into SQLite (count=%d)", count)
	}
}

func TestOAuthDeviceFlowFullLifecycle(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	ctx := context.Background()

	issue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{
		DeviceName: "MacBook Pro",
		ClientName: "amg-cli",
	})
	if err != nil {
		t.Fatalf("create device code: %v", err)
	}
	assertOnlyOAuthAlphabet(t, issue.UserCode)
	if len(issue.DeviceCode) != 64 {
		t.Fatalf("expected 64-char hex device_code, got len=%d", len(issue.DeviceCode))
	}
	if _, err := hex.DecodeString(issue.DeviceCode); err != nil {
		t.Fatalf("device_code not valid hex: %v", err)
	}
	if issue.ExpiresIn != 600 || issue.Interval != 5 {
		t.Fatalf("unexpected defaults: expires_in=%d interval=%d", issue.ExpiresIn, issue.Interval)
	}
	assertPlaintextAbsentFromDB(t, svc, issue.DeviceCode)

	pending, err := svc.ListPendingOAuthDeviceCodes(ctx)
	if err != nil {
		t.Fatalf("list pending: %v", err)
	}
	if len(pending) != 1 || pending[0].UserCode != issue.UserCode || pending[0].Status != model.OAuthDeviceStatusPending {
		t.Fatalf("unexpected pending list: %+v", pending)
	}

	// Poll #1 -> authorization_pending.
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode); !errors.Is(err, model.ErrOAuthAuthorizationPending) {
		t.Fatalf("expected authorization_pending on first poll, got %v", err)
	}

	// Fast polls -> slow_down stepping by +5s capped at 30s.
	for _, wantInterval := range []int{10, 15, 20, 25, 30, 30} {
		now = now.Add(time.Second)
		_, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode)
		if !errors.Is(err, model.ErrOAuthSlowDown) {
			t.Fatalf("expected slow_down, got %v", err)
		}
		var slow *model.OAuthSlowDownError
		if !errors.As(err, &slow) || slow.Interval != wantInterval {
			t.Fatalf("expected slow_down interval %d, got %v", wantInterval, err)
		}
	}

	// Waiting full interval resets to authorization_pending.
	now = now.Add(30 * time.Second)
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode); !errors.Is(err, model.ErrOAuthAuthorizationPending) {
		t.Fatalf("expected authorization_pending after waiting interval, got %v", err)
	}

	// Approve with readable slug using unnormalized user_code. No token minted yet!
	unnorm := strings.ToLower(strings.ReplaceAll(issue.UserCode, "-", " "))
	approved, err := svc.ApproveOAuthDeviceCode(ctx, unnorm, "my-laptop-1")
	if err != nil {
		t.Fatalf("approve device code: %v", err)
	}
	if approved.Status != model.OAuthDeviceStatusApproved || approved.RequestedTokenID != "my-laptop-1" || approved.ApprovedAt == nil {
		t.Fatalf("unexpected approved record: %+v", approved)
	}
	if tokens, err := svc.ListOAuthClientTokens(ctx, true); err != nil || len(tokens) != 0 {
		t.Fatalf("approve must not mint token yet, got len=%d err=%v", len(tokens), err)
	}
	// Approving twice conflicts.
	if _, err := svc.ApproveOAuthDeviceCode(ctx, issue.UserCode, ""); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict on double approve, got %v", err)
	}

	// Pending list no longer includes approved code.
	if pending, err := svc.ListPendingOAuthDeviceCodes(ctx); err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending after approve, got len=%d err=%v", len(pending), err)
	}

	// Exchange mints plaintext access token ONCE.
	ex, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode)
	if err != nil {
		t.Fatalf("exchange approved device code: %v", err)
	}
	if !strings.HasPrefix(ex.AccessToken, "amg_tok_") || len(ex.AccessToken) != len("amg_tok_")+64 {
		t.Fatalf("unexpected access token format: %q", ex.AccessToken)
	}
	if ex.TokenType != "Bearer" || ex.TokenID != "my-laptop-1" || ex.DeviceName != "MacBook Pro" {
		t.Fatalf("unexpected exchange result: %+v", ex)
	}
	assertPlaintextAbsentFromDB(t, svc, issue.DeviceCode)
	assertPlaintextAbsentFromDB(t, svc, ex.AccessToken)

	// Replay exchange fails with invalid_grant.
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode); !errors.Is(err, model.ErrOAuthInvalidGrant) {
		t.Fatalf("expected invalid_grant on replay exchange, got %v", err)
	}

	// Verify active token.
	verified, err := svc.VerifyOAuthClientToken(ctx, ex.AccessToken)
	if err != nil {
		t.Fatalf("verify active token: %v", err)
	}
	if verified.ID != "my-laptop-1" || !verified.HasScope("client") || verified.HasScope("admin") {
		t.Fatalf("unexpected verified token: %+v", verified)
	}
	if _, err := svc.VerifyOAuthClientToken(ctx, ex.AccessToken+"x"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected unauthorized for bad token, got %v", err)
	}

	// Touch last_used_at.
	usedAt := now.Add(2 * time.Minute)
	if err := svc.TouchOAuthClientTokenLastUsed(ctx, verified.ID, usedAt); err != nil {
		t.Fatalf("touch last_used_at: %v", err)
	}
	activeTokens, err := svc.ListOAuthClientTokens(ctx, false)
	if err != nil || len(activeTokens) != 1 {
		t.Fatalf("expected 1 active token, got %d err=%v", len(activeTokens), err)
	}
	if activeTokens[0].LastUsedAt == nil || !activeTokens[0].LastUsedAt.Equal(usedAt) {
		t.Fatalf("expected last_used_at=%v, got %v", usedAt, activeTokens[0].LastUsedAt)
	}

	// Revoke token -> verify fails; missing token -> ErrNotFound.
	if err := svc.RevokeOAuthClientToken(ctx, "does-not-exist"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound revoking missing token, got %v", err)
	}
	if err := svc.RevokeOAuthClientToken(ctx, verified.ID); err != nil {
		t.Fatalf("revoke token: %v", err)
	}
	if _, err := svc.VerifyOAuthClientToken(ctx, ex.AccessToken); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected unauthorized after revoke, got %v", err)
	}
	if activeTokens, err := svc.ListOAuthClientTokens(ctx, false); err != nil || len(activeTokens) != 0 {
		t.Fatalf("expected 0 active tokens after revoke, got %d err=%v", len(activeTokens), err)
	}
	allTokens, err := svc.ListOAuthClientTokens(ctx, true)
	if err != nil || len(allTokens) != 1 || allTokens[0].RevokedAt == nil {
		t.Fatalf("expected 1 revoked token in full list, got %+v err=%v", allTokens, err)
	}
}

func TestOAuthDeviceFlowDenyAndExpiry(t *testing.T) {
	now := time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	ctx := context.Background()

	// Deny flow.
	deniedIssue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "box-1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DenyOAuthDeviceCode(ctx, "  "+strings.ToLower(strings.ReplaceAll(deniedIssue.UserCode, "-", ""))+"  "); err != nil {
		t.Fatalf("deny device code: %v", err)
	}
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, deniedIssue.DeviceCode); !errors.Is(err, model.ErrOAuthAccessDenied) {
		t.Fatalf("expected access_denied, got %v", err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, deniedIssue.UserCode, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found approving denied code, got %v", err)
	}

	// Pending expiry flow.
	expPending, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{
		DeviceName: "box-pending",
		ExpiresIn:  30,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Approved-then-expired flow.
	expApproved, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{
		DeviceName: "box-approved",
		ExpiresIn:  30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, expApproved.UserCode, ""); err != nil {
		t.Fatal(err)
	}

	now = now.Add(31 * time.Second)
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, expPending.DeviceCode); !errors.Is(err, model.ErrOAuthExpiredToken) {
		t.Fatalf("expected expired_token for pending code, got %v", err)
	}
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, expApproved.DeviceCode); !errors.Is(err, model.ErrOAuthExpiredToken) {
		t.Fatalf("expected expired_token for approved-then-expired code, got %v", err)
	}
	if tokens, err := svc.ListOAuthClientTokens(ctx, true); err != nil || len(tokens) != 0 {
		t.Fatalf("expired approved code must never mint token, got len=%d err=%v", len(tokens), err)
	}
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, "unknown-device-code"); !errors.Is(err, model.ErrOAuthInvalidGrant) {
		t.Fatalf("expected invalid_grant for unknown device code, got %v", err)
	}
	if _, err := svc.ExchangeOAuthDeviceCode(ctx, "   "); !errors.Is(err, model.ErrOAuthInvalidGrant) {
		t.Fatalf("expected invalid_grant for empty device code, got %v", err)
	}
}

func TestOAuthDeviceFlowSlugDerivationAndCollisions(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	ctx := context.Background()

	// Invalid user_code and invalid requested slug.
	if _, err := svc.ApproveOAuthDeviceCode(ctx, "AAAA-EEEE", ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for vowels in user_code, got %v", err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, "BCDF-GHJK", "Bad Slug!"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected ErrInvalid for invalid slug, got %v", err)
	}

	// Auto-derive dev-<slug> and collision suffixes -2, -3.
	var ids []string
	for i := 0; i < 3; i++ {
		issue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "Work MacBook!"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.ApproveOAuthDeviceCode(ctx, issue.UserCode, ""); err != nil {
			t.Fatal(err)
		}
		ex, err := svc.ExchangeOAuthDeviceCode(ctx, issue.DeviceCode)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, ex.TokenID)
	}
	if ids[0] != "dev-work-macbook" || ids[1] != "dev-work-macbook-2" || ids[2] != "dev-work-macbook-3" {
		t.Fatalf("unexpected derived token ids: %v", ids)
	}

	// Requested slug colliding with existing token fails.
	dupIssue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "other"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, dupIssue.UserCode, "dev-work-macbook"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for existing token id, got %v", err)
	}

	// Two pending approvals cannot reserve the same requested token id.
	r1, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "r2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, r1.UserCode, "edge-box"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, r2.UserCode, "edge-box"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for reserved slug, got %v", err)
	}

	// Non-ASCII device name falls back to tok_<12hex>.
	nonASCII, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "我的电脑"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApproveOAuthDeviceCode(ctx, nonASCII.UserCode, ""); err != nil {
		t.Fatal(err)
	}
	fallbackEx, err := svc.ExchangeOAuthDeviceCode(ctx, nonASCII.DeviceCode)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(fallbackEx.TokenID, "tok_") || len(fallbackEx.TokenID) != 16 {
		t.Fatalf("expected tok_<12hex> fallback, got %q", fallbackEx.TokenID)
	}
}

func TestOAuthDeviceFlowPendingCapAndConcurrentExchange(t *testing.T) {
	now := time.Date(2026, 12, 1, 13, 0, 0, 0, time.UTC)
	svc := ownerInboxCore(t)
	svc.now = func() time.Time { return now }
	ctx := context.Background()

	var first model.OAuthDeviceCodeIssue
	for i := 0; i < oauthMaxPendingDeviceCodes; i++ {
		issue, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{
			DeviceName: fmt.Sprintf("dev-%d", i),
		})
		if err != nil {
			t.Fatalf("create pending %d: %v", i, err)
		}
		if i == 0 {
			first = issue
		}
	}
	if _, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "overflow"}); !errors.Is(err, ErrConflict) || !errors.Is(err, model.ErrOAuthTooManyPending) {
		t.Fatalf("expected ErrConflict/ErrOAuthTooManyPending at cap, got %v", err)
	}

	// Approving one frees a slot and lets us test concurrent exchange atomicity.
	if _, err := svc.ApproveOAuthDeviceCode(ctx, first.UserCode, "race-tok"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateOAuthDeviceCode(ctx, model.OAuthDeviceCodeCreateRequest{DeviceName: "after-approve"}); err != nil {
		t.Fatalf("expected slot freed after approve, got %v", err)
	}

	const workers = 12
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var successes int
	var invalidGrants int
	var otherErrs []error

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.ExchangeOAuthDeviceCode(ctx, first.DeviceCode)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			case errors.Is(err, model.ErrOAuthInvalidGrant):
				invalidGrants++
			default:
				otherErrs = append(otherErrs, err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if successes != 1 || invalidGrants != workers-1 || len(otherErrs) != 0 {
		t.Fatalf("concurrent exchange race mismatch: successes=%d invalid_grant=%d other=%v",
			successes, invalidGrants, otherErrs)
	}
	tokens, err := svc.ListOAuthClientTokens(ctx, true)
	if err != nil || len(tokens) != 1 || tokens[0].ID != "race-tok" {
		t.Fatalf("expected exactly 1 minted token, got %+v err=%v", tokens, err)
	}
}

func TestSourceHeaderCredentialDropsAppToken(t *testing.T) {
	headers := map[string]string{
		"X-AMG-App-Token": "secret-app-token",
		"x-amg-app-token": "secret-app-token-2",
		"X-Request-Id":    "req-42",
	}
	cleaned := sanitizeSourceHeaders(headers)
	if _, ok := cleaned["X-AMG-App-Token"]; ok {
		t.Fatalf("X-AMG-App-Token must be stripped, got %+v", cleaned)
	}
	if _, ok := cleaned["x-amg-app-token"]; ok {
		t.Fatalf("x-amg-app-token must be stripped, got %+v", cleaned)
	}
	if cleaned["X-Request-Id"] != "req-42" {
		t.Fatalf("expected X-Request-Id preserved, got %+v", cleaned)
	}
}
