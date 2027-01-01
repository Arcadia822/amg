package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	// RFC 8628 §6.1 unambiguous uppercase consonant alphabet (20 symbols).
	oauthUserCodeAlphabet = "BCDFGHJKLMNPQRSTVWXZ"
	oauthUserCodeLen      = 8

	oauthDefaultExpiresIn      = 600 // 10 minutes
	oauthMaxExpiresIn          = 1800
	oauthDefaultIntervalSec    = 5
	oauthSlowDownStepSec       = 5
	oauthMaxIntervalSec        = 30
	oauthMaxPendingDeviceCodes = 200

	oauthDeviceCodeBytes   = 32
	oauthAccessTokenBytes  = 32
	oauthAccessTokenPrefix = "amg_tok_"
	oauthFallbackIDBytes   = 6 // 12 hex characters
	oauthMaxSlugAttempts   = 16
	oauthMaxSuffixAttempts = 100
	oauthMaxDeviceBaseSlug = 54 // "dev-" (4) + base (54) + "-100" (4) = 62 <= 64
)

// NormalizeOAuthUserCode trims, uppercases, strips spaces and hyphens, and
// reformats an 8-character code as XXXX-XXXX.
func NormalizeOAuthUserCode(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(strings.TrimSpace(raw)) {
		if r == ' ' || r == '-' || r == '\t' || r == '\n' || r == '\r' {
			continue
		}
		b.WriteRune(r)
	}
	compact := b.String()
	if len(compact) == oauthUserCodeLen {
		return compact[:4] + "-" + compact[4:]
	}
	return compact
}

func validateOAuthUserCode(raw string) (string, error) {
	normalized := NormalizeOAuthUserCode(raw)
	if len(normalized) != oauthUserCodeLen+1 || normalized[4] != '-' {
		return "", fmt.Errorf("%w: invalid user_code format", ErrInvalid)
	}
	for i := 0; i < len(normalized); i++ {
		if i == 4 {
			continue
		}
		if !strings.ContainsRune(oauthUserCodeAlphabet, rune(normalized[i])) {
			return "", fmt.Errorf("%w: invalid character in user_code", ErrInvalid)
		}
	}
	return normalized, nil
}

func generateOAuthUserCode() (string, error) {
	alphaLen := big.NewInt(int64(len(oauthUserCodeAlphabet)))
	buf := make([]byte, oauthUserCodeLen)
	for i := range buf {
		n, err := rand.Int(rand.Reader, alphaLen)
		if err != nil {
			return "", fmt.Errorf("generate oauth user code: %w", err)
		}
		buf[i] = oauthUserCodeAlphabet[n.Int64()]
	}
	return string(buf[:4]) + "-" + string(buf[4:]), nil
}

func generateOAuthSecretHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate oauth secret: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func hashOAuthSecret(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func normalizeOAuthScopes(scopes []string) []string {
	seen := make(map[string]struct{}, len(scopes))
	out := make([]string, 0, len(scopes))
	for _, s := range scopes {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	if len(out) == 0 {
		return []string{"client"}
	}
	return out
}

func parseOAuthScopes(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{"client"}
	}
	var scopes []string
	if err := json.Unmarshal([]byte(raw), &scopes); err != nil {
		return []string{"client"}
	}
	return normalizeOAuthScopes(scopes)
}

func slugifyOAuthDeviceName(name string) string {
	var b strings.Builder
	lastDash := true
	for _, r := range strings.ToLower(strings.TrimSpace(name)) {
		isAlnum := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if isAlnum {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	slug := strings.Trim(b.String(), "-")
	if len(slug) > oauthMaxDeviceBaseSlug {
		slug = strings.Trim(slug[:oauthMaxDeviceBaseSlug], "-")
	}
	return slug
}

func oauthTokenIDExistsTx(ctx context.Context, tx *sql.Tx, tokenID string) (bool, error) {
	var existing string
	err := tx.QueryRowContext(ctx, `SELECT id FROM oauth_client_tokens WHERE id = ?`, tokenID).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func deriveOAuthTokenIDTx(ctx context.Context, tx *sql.Tx, requestedTokenID, deviceName string) (string, error) {
	if requestedTokenID != "" {
		exists, err := oauthTokenIDExistsTx(ctx, tx, requestedTokenID)
		if err != nil {
			return "", fmt.Errorf("check requested token id: %w", err)
		}
		if exists {
			return "", fmt.Errorf("%w: token id %q is already in use", ErrConflict, requestedTokenID)
		}
		return requestedTokenID, nil
	}
	if slug := slugifyOAuthDeviceName(deviceName); slug != "" {
		base := "dev-" + slug
		exists, err := oauthTokenIDExistsTx(ctx, tx, base)
		if err != nil {
			return "", fmt.Errorf("check derived token id: %w", err)
		}
		if !exists {
			return base, nil
		}
		for i := 2; i < 2+oauthMaxSuffixAttempts; i++ {
			candidate := fmt.Sprintf("%s-%d", base, i)
			exists, err := oauthTokenIDExistsTx(ctx, tx, candidate)
			if err != nil {
				return "", fmt.Errorf("check suffixed token id: %w", err)
			}
			if !exists {
				return candidate, nil
			}
		}
	}
	for range oauthMaxSlugAttempts {
		suffix, err := generateOAuthSecretHex(oauthFallbackIDBytes)
		if err != nil {
			return "", err
		}
		candidate := "tok_" + suffix
		exists, err := oauthTokenIDExistsTx(ctx, tx, candidate)
		if err != nil {
			return "", fmt.Errorf("check fallback token id: %w", err)
		}
		if !exists {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("failed to allocate unique oauth token id")
}

func expireOAuthDeviceCodesTx(ctx context.Context, tx *sql.Tx, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE oauth_device_codes
		SET status = ?
		WHERE status IN (?, ?) AND expires_at <= ?
	`, model.OAuthDeviceStatusExpired, model.OAuthDeviceStatusPending, model.OAuthDeviceStatusApproved, now)
	return err
}

func nullableTimePtr(nt sql.NullTime) *time.Time {
	if !nt.Valid {
		return nil
	}
	t := nt.Time.UTC()
	return &t
}

func isSQLiteUniqueErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "UNIQUE constraint failed")
}

// CreateOAuthDeviceCode creates a new RFC 8628 pending device authorization code.
// It returns the plaintext device_code exactly once; only its SHA-256 hex digest is persisted.
func (s *Service) CreateOAuthDeviceCode(ctx context.Context, req model.OAuthDeviceCodeCreateRequest) (model.OAuthDeviceCodeIssue, error) {
	expiresIn := req.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = oauthDefaultExpiresIn
	} else if expiresIn > oauthMaxExpiresIn {
		expiresIn = oauthMaxExpiresIn
	}
	intervalSec := req.Interval
	if intervalSec <= 0 {
		intervalSec = oauthDefaultIntervalSec
	} else if intervalSec > oauthMaxIntervalSec {
		intervalSec = oauthMaxIntervalSec
	}
	scopes := normalizeOAuthScopes(req.Scopes)
	scopesJSON, err := json.Marshal(scopes)
	if err != nil {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("marshal oauth scopes: %w", err)
	}
	deviceName := strings.TrimSpace(req.DeviceName)
	clientName := strings.TrimSpace(req.ClientName)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OAuthDeviceCodeIssue{}, ErrClosed
	}

	now := s.currentUTC()
	expiresAt := now.Add(time.Duration(expiresIn) * time.Second)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("begin oauth device code tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := expireOAuthDeviceCodesTx(ctx, tx, now); err != nil {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("expire stale oauth device codes: %w", err)
	}

	var pendingCount int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM oauth_device_codes
		WHERE status = ? AND expires_at > ?
	`, model.OAuthDeviceStatusPending, now).Scan(&pendingCount); err != nil {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("count pending oauth device codes: %w", err)
	}
	if pendingCount >= oauthMaxPendingDeviceCodes {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("%w: %w: maximum pending device codes (%d) reached",
			ErrConflict, model.ErrOAuthTooManyPending, oauthMaxPendingDeviceCodes)
	}

	deviceCode, err := generateOAuthSecretHex(oauthDeviceCodeBytes)
	if err != nil {
		return model.OAuthDeviceCodeIssue{}, err
	}
	deviceCodeHash := hashOAuthSecret(deviceCode)
	id := generateID("dcode")

	var userCode string
	inserted := false
	for range oauthMaxSlugAttempts {
		candidate, err := generateOAuthUserCode()
		if err != nil {
			return model.OAuthDeviceCodeIssue{}, err
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO oauth_device_codes (
				id, device_code_hash, user_code, device_name, client_name,
				scopes_json, status, requested_token_id, issued_token_id,
				interval_sec, expires_at, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, '', '', ?, ?, ?)
		`, id, deviceCodeHash, candidate, deviceName, clientName,
			string(scopesJSON), model.OAuthDeviceStatusPending, intervalSec, expiresAt, now)
		if err != nil {
			if isSQLiteUniqueErr(err) {
				continue
			}
			return model.OAuthDeviceCodeIssue{}, fmt.Errorf("insert oauth device code: %w", err)
		}
		userCode = candidate
		inserted = true
		break
	}
	if !inserted {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("failed to allocate unique oauth user code")
	}

	if err := tx.Commit(); err != nil {
		return model.OAuthDeviceCodeIssue{}, fmt.Errorf("commit oauth device code: %w", err)
	}

	return model.OAuthDeviceCodeIssue{
		ID:         id,
		DeviceCode: deviceCode,
		UserCode:   userCode,
		DeviceName: deviceName,
		ClientName: clientName,
		Scopes:     scopes,
		ExpiresIn:  expiresIn,
		Interval:   intervalSec,
		ExpiresAt:  expiresAt,
		CreatedAt:  now,
	}, nil
}

func scanOAuthDeviceCode(scanner interface{ Scan(...any) error }) (model.OAuthDeviceCode, error) {
	var rec model.OAuthDeviceCode
	var scopesJSON, status string
	var lastPolled, approved, denied, consumed sql.NullTime
	err := scanner.Scan(
		&rec.ID,
		&rec.UserCode,
		&rec.DeviceName,
		&rec.ClientName,
		&scopesJSON,
		&status,
		&rec.RequestedTokenID,
		&rec.IssuedTokenID,
		&rec.Interval,
		&lastPolled,
		&approved,
		&denied,
		&consumed,
		&rec.ExpiresAt,
		&rec.CreatedAt,
	)
	if err != nil {
		return model.OAuthDeviceCode{}, err
	}
	rec.Scopes = parseOAuthScopes(scopesJSON)
	rec.Status = model.OAuthDeviceStatus(status)
	rec.LastPolledAt = nullableTimePtr(lastPolled)
	rec.ApprovedAt = nullableTimePtr(approved)
	rec.DeniedAt = nullableTimePtr(denied)
	rec.ConsumedAt = nullableTimePtr(consumed)
	rec.ExpiresAt = rec.ExpiresAt.UTC()
	rec.CreatedAt = rec.CreatedAt.UTC()
	return rec, nil
}

const selectOAuthDeviceCodeCols = `
	id, user_code, device_name, client_name, scopes_json, status,
	requested_token_id, issued_token_id, interval_sec,
	last_polled_at, approved_at, denied_at, consumed_at, expires_at, created_at
`

// ListPendingOAuthDeviceCodes marks expired device codes and returns all currently pending authorizations.
func (s *Service) ListPendingOAuthDeviceCodes(ctx context.Context) ([]model.OAuthDeviceCode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	now := s.currentUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin list pending oauth tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := expireOAuthDeviceCodesTx(ctx, tx, now); err != nil {
		return nil, fmt.Errorf("expire stale oauth device codes: %w", err)
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT `+selectOAuthDeviceCodeCols+`
		FROM oauth_device_codes
		WHERE status = ?
		ORDER BY created_at ASC, id ASC
	`, model.OAuthDeviceStatusPending)
	if err != nil {
		return nil, fmt.Errorf("query pending oauth device codes: %w", err)
	}
	defer rows.Close()

	out := make([]model.OAuthDeviceCode, 0)
	for rows.Next() {
		rec, err := scanOAuthDeviceCode(rows)
		if err != nil {
			return nil, fmt.Errorf("scan pending oauth device code: %w", err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending oauth device codes: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit list pending oauth tx: %w", err)
	}
	return out, nil
}

// ApproveOAuthDeviceCode transitions a pending device code to approved without minting any token.
// An optional requestedTokenID is validated via model.ValidateSlug and checked for uniqueness.
func (s *Service) ApproveOAuthDeviceCode(ctx context.Context, userCode, requestedTokenID string) (model.OAuthDeviceCode, error) {
	normalizedCode, err := validateOAuthUserCode(userCode)
	if err != nil {
		return model.OAuthDeviceCode{}, err
	}
	if requestedTokenID != "" {
		validated, err := model.ValidateSlug(requestedTokenID)
		if err != nil {
			return model.OAuthDeviceCode{}, fmt.Errorf("%w: invalid requested token_id: %v", ErrInvalid, err)
		}
		requestedTokenID = validated
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OAuthDeviceCode{}, ErrClosed
	}

	now := s.currentUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("begin approve oauth tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := expireOAuthDeviceCodesTx(ctx, tx, now); err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("expire stale oauth device codes: %w", err)
	}

	rec, err := scanOAuthDeviceCode(tx.QueryRowContext(ctx, `
		SELECT `+selectOAuthDeviceCodeCols+`
		FROM oauth_device_codes
		WHERE user_code = ? AND status IN (?, ?)
	`, normalizedCode, model.OAuthDeviceStatusPending, model.OAuthDeviceStatusApproved))
	if errors.Is(err, sql.ErrNoRows) {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: no pending device code %s", ErrNotFound, normalizedCode)
	}
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("lookup oauth device code: %w", err)
	}
	if rec.Status != model.OAuthDeviceStatusPending {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: device code %s is already %s", ErrConflict, normalizedCode, rec.Status)
	}

	if requestedTokenID != "" {
		exists, err := oauthTokenIDExistsTx(ctx, tx, requestedTokenID)
		if err != nil {
			return model.OAuthDeviceCode{}, fmt.Errorf("check requested token id: %w", err)
		}
		if exists {
			return model.OAuthDeviceCode{}, fmt.Errorf("%w: token id %q already exists", ErrConflict, requestedTokenID)
		}
		var reservedBy string
		err = tx.QueryRowContext(ctx, `
			SELECT id FROM oauth_device_codes
			WHERE requested_token_id = ? AND status IN (?, ?) AND id != ?
		`, requestedTokenID, model.OAuthDeviceStatusPending, model.OAuthDeviceStatusApproved, rec.ID).Scan(&reservedBy)
		if err == nil {
			return model.OAuthDeviceCode{}, fmt.Errorf("%w: token id %q is already reserved by another pending authorization", ErrConflict, requestedTokenID)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return model.OAuthDeviceCode{}, fmt.Errorf("check reserved token id: %w", err)
		}
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE oauth_device_codes
		SET status = ?, requested_token_id = ?, approved_at = ?
		WHERE id = ? AND status = ? AND expires_at > ?
	`, model.OAuthDeviceStatusApproved, requestedTokenID, now, rec.ID, model.OAuthDeviceStatusPending, now)
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("approve oauth device code: %w", err)
	}
	if affected, err := res.RowsAffected(); err != nil || affected != 1 {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: device code %s could not be approved", ErrConflict, normalizedCode)
	}

	if err := tx.Commit(); err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("commit approve oauth tx: %w", err)
	}

	rec.Status = model.OAuthDeviceStatusApproved
	rec.RequestedTokenID = requestedTokenID
	rec.ApprovedAt = &now
	return rec, nil
}

// DenyOAuthDeviceCode transitions a pending device code to denied.
func (s *Service) DenyOAuthDeviceCode(ctx context.Context, userCode string) (model.OAuthDeviceCode, error) {
	normalizedCode, err := validateOAuthUserCode(userCode)
	if err != nil {
		return model.OAuthDeviceCode{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OAuthDeviceCode{}, ErrClosed
	}

	now := s.currentUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("begin deny oauth tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := expireOAuthDeviceCodesTx(ctx, tx, now); err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("expire stale oauth device codes: %w", err)
	}

	rec, err := scanOAuthDeviceCode(tx.QueryRowContext(ctx, `
		SELECT `+selectOAuthDeviceCodeCols+`
		FROM oauth_device_codes
		WHERE user_code = ? AND status IN (?, ?)
	`, normalizedCode, model.OAuthDeviceStatusPending, model.OAuthDeviceStatusApproved))
	if errors.Is(err, sql.ErrNoRows) {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: no pending device code %s", ErrNotFound, normalizedCode)
	}
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("lookup oauth device code: %w", err)
	}
	if rec.Status != model.OAuthDeviceStatusPending {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: device code %s is already %s", ErrConflict, normalizedCode, rec.Status)
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE oauth_device_codes
		SET status = ?, denied_at = ?
		WHERE id = ? AND status = ? AND expires_at > ?
	`, model.OAuthDeviceStatusDenied, now, rec.ID, model.OAuthDeviceStatusPending, now)
	if err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("deny oauth device code: %w", err)
	}
	if affected, err := res.RowsAffected(); err != nil || affected != 1 {
		return model.OAuthDeviceCode{}, fmt.Errorf("%w: device code %s could not be denied", ErrConflict, normalizedCode)
	}

	if err := tx.Commit(); err != nil {
		return model.OAuthDeviceCode{}, fmt.Errorf("commit deny oauth tx: %w", err)
	}

	rec.Status = model.OAuthDeviceStatusDenied
	rec.DeniedAt = &now
	return rec, nil
}

// ExchangeOAuthDeviceCode implements RFC 8628 token polling and one-time access token minting.
// Only the SHA-256 hash of the minted token is stored; the plaintext AccessToken is returned once.
func (s *Service) ExchangeOAuthDeviceCode(ctx context.Context, deviceCode string) (model.OAuthTokenExchangeResult, error) {
	if strings.TrimSpace(deviceCode) == "" {
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
	}
	deviceCodeHash := hashOAuthSecret(deviceCode)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OAuthTokenExchangeResult{}, ErrClosed
	}

	now := s.currentUTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.OAuthTokenExchangeResult{}, fmt.Errorf("begin exchange oauth tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var storedHash string
	var rec model.OAuthDeviceCode
	var scopesJSON, status string
	var lastPolled, approved, denied, consumed sql.NullTime
	err = tx.QueryRowContext(ctx, `
		SELECT device_code_hash, `+selectOAuthDeviceCodeCols+`
		FROM oauth_device_codes
		WHERE device_code_hash = ?
	`, deviceCodeHash).Scan(
		&storedHash,
		&rec.ID,
		&rec.UserCode,
		&rec.DeviceName,
		&rec.ClientName,
		&scopesJSON,
		&status,
		&rec.RequestedTokenID,
		&rec.IssuedTokenID,
		&rec.Interval,
		&lastPolled,
		&approved,
		&denied,
		&consumed,
		&rec.ExpiresAt,
		&rec.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
	}
	if err != nil {
		return model.OAuthTokenExchangeResult{}, fmt.Errorf("lookup oauth device code hash: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(storedHash), []byte(deviceCodeHash)) != 1 {
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
	}

	rec.Scopes = parseOAuthScopes(scopesJSON)
	rec.Status = model.OAuthDeviceStatus(status)
	rec.LastPolledAt = nullableTimePtr(lastPolled)
	rec.ExpiresAt = rec.ExpiresAt.UTC()
	if rec.Interval <= 0 {
		rec.Interval = oauthDefaultIntervalSec
	}

	if (rec.Status == model.OAuthDeviceStatusPending || rec.Status == model.OAuthDeviceStatusApproved) && !rec.ExpiresAt.After(now) {
		if _, err := tx.ExecContext(ctx, `
			UPDATE oauth_device_codes
			SET status = ?
			WHERE id = ? AND status IN (?, ?)
		`, model.OAuthDeviceStatusExpired, rec.ID, model.OAuthDeviceStatusPending, model.OAuthDeviceStatusApproved); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("mark oauth device code expired: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("commit expired oauth device code: %w", err)
		}
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthExpiredToken
	}

	switch rec.Status {
	case model.OAuthDeviceStatusExpired:
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthExpiredToken
	case model.OAuthDeviceStatusDenied:
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthAccessDenied
	case model.OAuthDeviceStatusConsumed:
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
	case model.OAuthDeviceStatusPending:
		if rec.LastPolledAt != nil && now.Sub(*rec.LastPolledAt) < time.Duration(rec.Interval)*time.Second {
			nextInterval := rec.Interval + oauthSlowDownStepSec
			if nextInterval > oauthMaxIntervalSec {
				nextInterval = oauthMaxIntervalSec
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE oauth_device_codes
				SET interval_sec = ?, last_polled_at = ?
				WHERE id = ? AND status = ?
			`, nextInterval, now, rec.ID, model.OAuthDeviceStatusPending); err != nil {
				return model.OAuthTokenExchangeResult{}, fmt.Errorf("update oauth slow_down state: %w", err)
			}
			if err := tx.Commit(); err != nil {
				return model.OAuthTokenExchangeResult{}, fmt.Errorf("commit oauth slow_down state: %w", err)
			}
			return model.OAuthTokenExchangeResult{}, &model.OAuthSlowDownError{Interval: nextInterval}
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE oauth_device_codes
			SET last_polled_at = ?
			WHERE id = ? AND status = ?
		`, now, rec.ID, model.OAuthDeviceStatusPending); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("update oauth last_polled_at: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("commit oauth pending poll: %w", err)
		}
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthAuthorizationPending

	case model.OAuthDeviceStatusApproved:
		tokenID, err := deriveOAuthTokenIDTx(ctx, tx, rec.RequestedTokenID, rec.DeviceName)
		if err != nil {
			return model.OAuthTokenExchangeResult{}, err
		}
		secretHex, err := generateOAuthSecretHex(oauthAccessTokenBytes)
		if err != nil {
			return model.OAuthTokenExchangeResult{}, err
		}
		rawToken := oauthAccessTokenPrefix + secretHex
		tokenHash := hashOAuthSecret(rawToken)

		res, err := tx.ExecContext(ctx, `
			UPDATE oauth_device_codes
			SET status = ?, issued_token_id = ?, consumed_at = ?
			WHERE id = ? AND status = ? AND expires_at > ?
		`, model.OAuthDeviceStatusConsumed, tokenID, now, rec.ID, model.OAuthDeviceStatusApproved, now)
		if err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("consume oauth device code: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("check consumed oauth device code rows: %w", err)
		}
		if affected != 1 {
			return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
		}

		canonicalScopesJSON, err := json.Marshal(rec.Scopes)
		if err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("marshal token scopes: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO oauth_client_tokens (
				id, device_name, client_name, token_hash, scopes_json, created_at
			) VALUES (?, ?, ?, ?, ?, ?)
		`, tokenID, rec.DeviceName, rec.ClientName, tokenHash, string(canonicalScopesJSON), now); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("insert oauth client token: %w", err)
		}

		if err := tx.Commit(); err != nil {
			return model.OAuthTokenExchangeResult{}, fmt.Errorf("commit oauth token exchange: %w", err)
		}
		return model.OAuthTokenExchangeResult{
			AccessToken: rawToken,
			TokenType:   "Bearer",
			TokenID:     tokenID,
			DeviceName:  rec.DeviceName,
			ClientName:  rec.ClientName,
			Scopes:      rec.Scopes,
		}, nil

	default:
		return model.OAuthTokenExchangeResult{}, model.ErrOAuthInvalidGrant
	}
}

// VerifyOAuthClientToken verifies a plaintext bearer token against active (non-revoked)
// token hashes using constant-time comparison.
func (s *Service) VerifyOAuthClientToken(ctx context.Context, rawToken string) (model.OAuthClientToken, error) {
	if strings.TrimSpace(rawToken) == "" {
		return model.OAuthClientToken{}, ErrUnauthorized
	}
	tokenHash := hashOAuthSecret(rawToken)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.OAuthClientToken{}, ErrClosed
	}

	var tok model.OAuthClientToken
	var storedHash, scopesJSON string
	var lastUsed, revoked sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT id, device_name, client_name, token_hash, scopes_json, created_at, last_used_at, revoked_at
		FROM oauth_client_tokens
		WHERE token_hash = ? AND revoked_at IS NULL
	`, tokenHash).Scan(
		&tok.ID,
		&tok.DeviceName,
		&tok.ClientName,
		&storedHash,
		&scopesJSON,
		&tok.CreatedAt,
		&lastUsed,
		&revoked,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.OAuthClientToken{}, ErrUnauthorized
	}
	if err != nil {
		return model.OAuthClientToken{}, fmt.Errorf("verify oauth client token: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(storedHash), []byte(tokenHash)) != 1 {
		return model.OAuthClientToken{}, ErrUnauthorized
	}

	tok.Scopes = parseOAuthScopes(scopesJSON)
	tok.CreatedAt = tok.CreatedAt.UTC()
	tok.LastUsedAt = nullableTimePtr(lastUsed)
	tok.RevokedAt = nullableTimePtr(revoked)
	return tok, nil
}

// TouchOAuthClientTokenLastUsed updates last_used_at for an active token.
func (s *Service) TouchOAuthClientTokenLastUsed(ctx context.Context, tokenID string, at time.Time) error {
	tokenID = strings.TrimSpace(tokenID)
	if tokenID == "" {
		return nil
	}
	if at.IsZero() {
		at = s.currentUTC()
	} else {
		at = at.UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	_, err := s.db.ExecContext(ctx, `
		UPDATE oauth_client_tokens
		SET last_used_at = ?
		WHERE id = ? AND revoked_at IS NULL
	`, at, tokenID)
	if err != nil {
		return fmt.Errorf("touch oauth client token last_used_at: %w", err)
	}
	return nil
}

// ListOAuthClientTokens returns metadata for issued client tokens without exposing hashes.
func (s *Service) ListOAuthClientTokens(ctx context.Context, includeRevoked bool) ([]model.OAuthClientToken, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}

	query := `
		SELECT id, device_name, client_name, scopes_json, created_at, last_used_at, revoked_at
		FROM oauth_client_tokens
	`
	if !includeRevoked {
		query += ` WHERE revoked_at IS NULL`
	}
	query += ` ORDER BY created_at DESC, id ASC`

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list oauth client tokens: %w", err)
	}
	defer rows.Close()

	out := make([]model.OAuthClientToken, 0)
	for rows.Next() {
		var tok model.OAuthClientToken
		var scopesJSON string
		var lastUsed, revoked sql.NullTime
		if err := rows.Scan(
			&tok.ID,
			&tok.DeviceName,
			&tok.ClientName,
			&scopesJSON,
			&tok.CreatedAt,
			&lastUsed,
			&revoked,
		); err != nil {
			return nil, fmt.Errorf("scan oauth client token: %w", err)
		}
		tok.Scopes = parseOAuthScopes(scopesJSON)
		tok.CreatedAt = tok.CreatedAt.UTC()
		tok.LastUsedAt = nullableTimePtr(lastUsed)
		tok.RevokedAt = nullableTimePtr(revoked)
		out = append(out, tok)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate oauth client tokens: %w", err)
	}
	return out, nil
}

// RevokeOAuthClientToken marks a token as revoked. Missing token IDs return ErrNotFound.
func (s *Service) RevokeOAuthClientToken(ctx context.Context, tokenID string) error {
	tokenID = strings.TrimSpace(tokenID)
	if tokenID == "" {
		return fmt.Errorf("%w: token id is required", ErrInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}

	now := s.currentUTC()
	res, err := s.db.ExecContext(ctx, `
		UPDATE oauth_client_tokens
		SET revoked_at = COALESCE(revoked_at, ?)
		WHERE id = ?
	`, now, tokenID)
	if err != nil {
		return fmt.Errorf("revoke oauth client token: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("check revoked oauth client token rows: %w", err)
	}
	if affected == 0 {
		return fmt.Errorf("%w: oauth client token %q", ErrNotFound, tokenID)
	}
	return nil
}
