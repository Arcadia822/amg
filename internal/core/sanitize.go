package core

import "strings"

// sourceHeaderCredential reports whether one caller-supplied source header name can
// carry a credential. The check is case-insensitive and works on the normalized
// name, so "Authorization", "AUTHORIZATION" and "authorization " are one case.
//
// The policy deliberately errs toward removal: a source descriptor is gateway
// metadata, and keeping a business header that merely looks credential-shaped costs
// nothing, while retaining a real one leaks a secret to every reader of the
// retained event.
func sourceHeaderCredential(name string) bool {
	normalized := strings.ToLower(strings.TrimSpace(name))
	if normalized == "" {
		return false
	}
	switch normalized {
	case "authorization", "proxy-authorization", "proxy_authorization",
		"cookie", "set-cookie", "set_cookie",
		"x-amg-session-id", "x-amg-session", "x-amg-token", "x-amg-app-token", "x-amg-management-key":
		return true
	}
	for _, marker := range []string{
		"authorization", "cookie", "api-key", "apikey", "auth-token", "access-token",
		"session-id", "session_id", "secret", "password", "credential",
	} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return false
}

// sanitizeSourceHeaders drops every credential-bearing header from a caller-supplied
// source descriptor. It returns the original map when nothing was removed, so the
// common case allocates nothing; otherwise it returns a copy holding only the
// headers that are safe to retain.
func sanitizeSourceHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return headers
	}
	removed := false
	for name := range headers {
		if sourceHeaderCredential(name) {
			removed = true
			break
		}
	}
	if !removed {
		return headers
	}
	cleaned := make(map[string]string, len(headers))
	for name, value := range headers {
		if sourceHeaderCredential(name) {
			continue
		}
		cleaned[name] = value
	}
	return cleaned
}
