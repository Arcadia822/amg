package model

import "time"

const (
	// DefaultMaxGroupHops caps autonomous @mention handoff chains when max_hops is not overridden.
	DefaultMaxGroupHops = 4
)

// Group kinds.
const (
	GroupKindPersistent = "persistent"
	GroupKindTemporary  = "temporary"
)

// Group lifecycle states.
const (
	GroupStatusActive = "active"
	GroupStatusClosed = "closed"
)

// Temporary group auto-close policies.
const (
	GroupClosePolicyAllMembersEnded  = "all_members_ended"
	GroupClosePolicyAnyMemberOffline = "any_member_offline"
	GroupClosePolicyManual           = "manual"
)

// GroupMember binds one unique mention handle inside a group to either a persistent
// owner_id or a concrete session_id.
type GroupMember struct {
	Handle    string    `json:"handle"`
	OwnerID   string    `json:"owner_id,omitempty"`
	SessionID string    `json:"session_id,omitempty"`
	JoinedAt  time.Time `json:"joined_at,omitempty"`
}

// Group represents a domain-neutral persistent or temporary discussion group.
type Group struct {
	ID               string         `json:"id"`
	Key              string         `json:"key,omitempty"`
	Kind             string         `json:"kind"`
	Title            string         `json:"title,omitempty"`
	Status           string         `json:"status"`
	ClosePolicy      string         `json:"close_policy,omitempty"`
	CloseReason      string         `json:"close_reason,omitempty"`
	ClosedBy         string         `json:"closed_by,omitempty"`
	ClosedAt         *time.Time     `json:"closed_at,omitempty"`
	ExpiresAt        *time.Time     `json:"expires_at,omitempty"`
	MaxHops          int            `json:"max_hops"`
	CreatedByOwner   string         `json:"created_by_owner,omitempty"`
	CreatedBySession string         `json:"created_by_session,omitempty"`
	Members          []GroupMember  `json:"members"`
	Stopped          bool           `json:"stopped"`
	StoppedBy        string         `json:"stopped_by,omitempty"`
	StoppedAt        *time.Time     `json:"stopped_at,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

// GroupMessage is one durable chronological message posted inside a group.
type GroupMessage struct {
	Seq             int64          `json:"seq"`
	ID              string         `json:"id"`
	GroupID         string         `json:"group_id"`
	SenderHandle    string         `json:"sender_handle"`
	SenderOwnerID   string         `json:"sender_owner_id,omitempty"`
	SenderSessionID string         `json:"sender_session_id,omitempty"`
	To              []string       `json:"to,omitempty"`
	Body            string         `json:"body"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	Mentions        []string       `json:"mentions"`
	Dispatched      []string       `json:"dispatched"`
	Hop             int            `json:"hop"`
	NextHop         int            `json:"next_hop"`
	Halted          bool           `json:"halted"`
	HaltReason      string         `json:"halt_reason,omitempty"`
	CreatedAt       time.Time      `json:"created_at"`
}

type GroupCreateRequest struct {
	ID               string         `json:"id,omitempty"`
	Key              string         `json:"key,omitempty"`
	Kind             string         `json:"kind,omitempty"`
	Title            string         `json:"title,omitempty"`
	Members          []GroupMember  `json:"members"`
	MaxHops          *int           `json:"max_hops,omitempty"`
	TTLSeconds       int64          `json:"ttl_seconds,omitempty"`
	ExpiresAt        string         `json:"expires_at,omitempty"`
	ClosePolicy      string         `json:"close_policy,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedByOwner   string         `json:"-"`
	CreatedBySession string         `json:"-"`
}

type GroupMembersUpdateRequest struct {
	GroupID string        `json:"group_id,omitempty"`
	Add     []GroupMember `json:"add,omitempty"`
	Remove  []string      `json:"remove,omitempty"`
	Replace bool          `json:"replace,omitempty"`
	Members []GroupMember `json:"members,omitempty"`
}

type GroupListFilter struct {
	Kind            string
	Status          string
	MemberOwnerID   string
	MemberSessionID string
}

type GroupPostRequest struct {
	GroupID           string         `json:"group_id,omitempty"`
	SenderHandle      string         `json:"sender_handle,omitempty"`
	SenderOwnerID     string         `json:"-"`
	SenderSessionID   string         `json:"-"`
	To                []string       `json:"to,omitempty"`
	Body              string         `json:"body"`
	Metadata          map[string]any `json:"metadata,omitempty"`
	Hop               int            `json:"hop,omitempty"`
	TrustedManagement bool           `json:"-"`
	BypassStop        bool           `json:"-"`
}

type GroupPostResult struct {
	Message         GroupMessage `json:"message"`
	UnknownMentions []string     `json:"unknown_mentions,omitempty"`
	DeliveredLive   []string     `json:"delivered_live,omitempty"`
	HeldOffline     []string     `json:"held_offline,omitempty"`
	Undelivered     []string     `json:"undelivered,omitempty"`
}

type GroupMessagesResponse struct {
	GroupID   string         `json:"group_id"`
	Key       string         `json:"key,omitempty"`
	Kind      string         `json:"kind"`
	Status    string         `json:"status"`
	Stopped   bool           `json:"stopped"`
	Messages  []GroupMessage `json:"messages"`
	Addressed []GroupMessage `json:"addressed,omitempty"`
	Context   []GroupMessage `json:"context,omitempty"`
}
