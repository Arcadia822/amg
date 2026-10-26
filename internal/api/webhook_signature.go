package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"sort"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// ErrWebhookSignature is the inbound signature rejection. A failure message names
// only its class - a missing signature, an unavailable secret, a mismatched digest
// or a scheme other than the declared one - plus the App and header involved. The
// request body, the presented signature and the stored secret are never part of it.
var ErrWebhookSignature = errors.New("webhook signature rejected")

func webhookSignatureError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrWebhookSignature, fmt.Sprintf(format, args...))
}

// declaredSignature is one App's signature rule resolved for the inbound boundary.
type declaredSignature struct {
	appID    string
	header   string
	scheme   string
	secret   string
	identity []string
}

// signatureRules lists the signature declarations of every enabled App. Disabling an
// App stops its rule with it: a disabled App neither recognizes nor verifies.
func (s *Server) signatureRules() []declaredSignature {
	if s.Plugins == nil {
		return nil
	}
	var rules []declaredSignature
	for _, app := range s.Plugins.Apps() {
		if !app.Enabled || app.Signature == nil {
			continue
		}
		rules = append(rules, declaredSignature{
			appID:    app.ID,
			header:   app.Signature.Header,
			scheme:   app.Signature.Scheme,
			secret:   app.Signature.Secret,
			identity: app.Signature.Identity,
		})
	}
	// The catalog order is not a contract, so the rules are sorted: which failure a
	// request reports never depends on map iteration order.
	sort.Slice(rules, func(i, j int) bool { return rules[i].appID < rules[j].appID })
	return rules
}

// declaredSignatureHeaders names the headers the gateway itself consumes as
// signatures. They are stripped from everything a plugin or a stored event could
// observe, so a declaration naming an unusual header is honoured by the boundary
// instead of relying on the fixed credential markers.
func (s *Server) declaredSignatureHeaders() []string {
	rules := s.signatureRules()
	out := make([]string, 0, len(rules))
	for _, rule := range rules {
		out = append(out, rule.header)
	}
	return out
}

// verifyWebhookSignature executes the declared rules against the raw request. It
// returns the App ids whose signature verified.
//
// A request that carries an App's identity header must also carry that App's
// signature: otherwise anyone could drop the signature header and have the payload
// stored as unverified. A request that carries neither is left to the ordinary
// recognition path and stays unverified.
func (s *Server) verifyWebhookSignature(ctx context.Context, header http.Header, body []byte) (map[string]bool, error) {
	rules := s.signatureRules()
	if len(rules) == 0 {
		return nil, nil
	}
	var vault model.VaultAccess
	if s.Core != nil {
		vault = s.Core.Vault()
	}

	verified := make(map[string]bool)
	for _, rule := range rules {
		presented := strings.TrimSpace(header.Get(rule.header))
		if presented == "" {
			for _, identity := range rule.identity {
				if strings.TrimSpace(header.Get(identity)) != "" {
					return nil, webhookSignatureError(
						"missing signature: app %q declares %s, and this request carries %s without it",
						rule.appID, rule.header, identity)
				}
			}
			continue
		}
		if vault == nil {
			return nil, webhookSignatureError("missing secret: app %q has no credential store to read %s from", rule.appID, rule.secret)
		}
		secret, err := vault.Value(ctx, rule.appID, rule.secret)
		if err != nil || secret == "" {
			return nil, webhookSignatureError("missing secret: app %q has no stored %s", rule.appID, rule.secret)
		}
		matches, schemeErr := matchDeclaredSignature(rule.scheme, presented, []byte(secret), body)
		if schemeErr != nil {
			return nil, webhookSignatureError("%s (app %q, header %s)", schemeErr.Error(), rule.appID, rule.header)
		}
		if !matches {
			return nil, webhookSignatureError("bad signature: the %s digest in %s does not match the request body (app %q)",
				rule.scheme, rule.header, rule.appID)
		}
		verified[rule.appID] = true
	}
	if len(verified) == 0 {
		return nil, nil
	}
	return verified, nil
}

// matchDeclaredSignature compares one presented header value with the digest of the
// raw body under the declared scheme. The comparison is constant time. A scheme
// error means the declared scheme cannot be executed at all; a false result without
// an error means the digest simply is not this body's.
func matchDeclaredSignature(scheme, presented string, secret, body []byte) (bool, error) {
	var newHash func() hash.Hash
	var prefix string
	switch scheme {
	case model.AppSignatureSHA256:
		newHash, prefix = sha256.New, "sha256="
	case model.AppSignatureSHA256Hex:
		newHash, prefix = sha256.New, ""
	case model.AppSignatureSHA1:
		newHash, prefix = sha1.New, "sha1="
	default:
		return false, fmt.Errorf("unsupported scheme: %q is not one the gateway can execute", scheme)
	}

	digest := presented
	switch {
	case prefix != "":
		if !strings.HasPrefix(digest, prefix) {
			return false, fmt.Errorf("unsupported scheme: the declared scheme expects a %s token", prefix)
		}
		digest = digest[len(prefix):]
	case strings.Contains(digest, "="):
		return false, fmt.Errorf("unsupported scheme: the declared scheme %q carries no token prefix", scheme)
	}

	presentedBytes, err := hex.DecodeString(digest)
	if err != nil {
		// A malformed digest is not the body's signature, but it is still the
		// declared scheme: the failure class stays "bad signature".
		return false, nil
	}
	mac := hmac.New(newHash, secret)
	mac.Write(body)
	return hmac.Equal(presentedBytes, mac.Sum(nil)), nil
}
