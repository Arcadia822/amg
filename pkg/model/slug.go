package model

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Shared readable-resource errors reused across core, plugin, and app packages
// without introducing import cycles.
var (
	// ErrConflict reports a uniqueness, ownership, liveness, or idempotency
	// payload conflict (mapped to HTTP 409).
	ErrConflict = errors.New("conflict")
	// ErrAmbiguous reports a readable key or name that matched more than one
	// candidate; inspect AmbiguousError.Candidates or specify an exact ID.
	ErrAmbiguous = errors.New("ambiguous")
)

// AmbiguousError reports the lookup query, resource kind, and candidate IDs
// when a readable identifier resolves to multiple resources.
type AmbiguousError struct {
	Query      string
	Kind       string
	Candidates []string
}

func (e *AmbiguousError) Error() string {
	kind := strings.TrimSpace(e.Kind)
	if kind == "" {
		kind = "resource"
	}
	return fmt.Sprintf("%s: %s %q matched multiple candidates (%s)", ErrAmbiguous, kind, e.Query, strings.Join(e.Candidates, ", "))
}

func (e *AmbiguousError) Unwrap() error { return ErrAmbiguous }

// Slug validation patterns for caller-supplied readable resource IDs.
var (
	strictSlugRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	agentSlugRE  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
)

// reservedIDPrefixes are namespaces owned by the gateway or internal routing.
// Caller-supplied readable IDs may never start with any of these prefixes.
var reservedIDPrefixes = []string{
	"superseded:",
	"session.",
	"agent.",
	"inbox.",
	"channel:",
}

// HasReservedIDPrefix reports whether id begins with a gateway-reserved prefix.
func HasReservedIDPrefix(id string) bool {
	lower := strings.ToLower(id)
	for _, prefix := range reservedIDPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// ValidateSlug validates a strict readable slug for inbox, group, task, timer,
// and subscription IDs: ^[a-z0-9][a-z0-9_-]{0,63}$, rejecting reserved prefixes
// and refusing leading/trailing whitespace instead of silently trimming it.
func ValidateSlug(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("id cannot be empty")
	}
	if HasReservedIDPrefix(raw) {
		return "", fmt.Errorf("id %q uses a reserved prefix", raw)
	}
	if !strictSlugRE.MatchString(raw) {
		return "", fmt.Errorf("id %q must match ^[a-z0-9][a-z0-9_-]{0,63}$", raw)
	}
	return raw, nil
}

// ValidateAgentSlug validates a readable agent ID: ^[a-z0-9][a-z0-9._-]{0,63}$,
// allowing dots such as "repo.luna" while rejecting reserved prefixes and
// whitespace/control characters.
func ValidateAgentSlug(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("agent id cannot be empty")
	}
	if HasReservedIDPrefix(raw) {
		return "", fmt.Errorf("agent id %q uses a reserved prefix", raw)
	}
	if !agentSlugRE.MatchString(raw) {
		return "", fmt.Errorf("agent id %q must match ^[a-z0-9][a-z0-9._-]{0,63}$", raw)
	}
	return raw, nil
}
