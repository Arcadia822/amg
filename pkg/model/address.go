package model

import "strings"

// The Inbox App's implicit addresses. Every registered session owns its
// SessionAddress and every stable owner identity owns its AgentAddress; unlike a
// named Inbox these need no token, and Core stamps SessionAddress(sender) as the
// reply address of every message it sends.
const (
	SessionAddressPrefix = "session."
	AgentAddressPrefix   = "agent."
)

// SessionAddress is the default Inbox address of one registered session.
func SessionAddress(sessionID string) string {
	return SessionAddressPrefix + sessionID
}

// AgentAddress is the default Inbox address of one stable owner identity.
func AgentAddress(ownerID string) string {
	return AgentAddressPrefix + ownerID
}

// DefaultAddressParts splits session.<id> and agent.<owner> into the addressed
// kind and identity. A named Inbox address, a channel target or a bare session id
// is not a default address and answers ok=false.
func DefaultAddressParts(address string) (kind, id string, ok bool) {
	switch {
	case strings.HasPrefix(address, SessionAddressPrefix):
		kind, id = "session", strings.TrimPrefix(address, SessionAddressPrefix)
	case strings.HasPrefix(address, AgentAddressPrefix):
		kind, id = "agent", strings.TrimPrefix(address, AgentAddressPrefix)
	default:
		return "", "", false
	}
	if id == "" || id != strings.TrimSpace(id) {
		return "", "", false
	}
	return kind, id, true
}

// IsDefaultAddress reports whether one target names an Inbox default address.
func IsDefaultAddress(address string) bool {
	_, _, ok := DefaultAddressParts(address)
	return ok
}
