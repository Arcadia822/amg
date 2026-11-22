package model

import "time"

const (
	// MaxOpsGroupHops caps autonomous @Name handoff chains inside a persistent ops group.
	MaxOpsGroupHops = 4
)

// Persistent ops group purposes matching Factory IO typed peer messaging.
const (
	OpsGroupPurposeStatus   = "status"
	OpsGroupPurposeQuestion = "question"
	OpsGroupPurposeHandoff  = "handoff"
)

// OpsGroupMember binds one persistent role in an ops group to its stable AMG owner_id.
type OpsGroupMember struct {
	Role    string `json:"role"`
	OwnerID string `json:"owner_id"`
}

// OpsGroup is a project/run-scoped persistent ops group strictly limited to the
// four persistent Factory roles (luna, hornet, operator, watcher).
type OpsGroup struct {
	ID         string           `json:"id"`
	ProjectKey string           `json:"project_key"`
	Title      string           `json:"title,omitempty"`
	Members    []OpsGroupMember `json:"members"`
	Stopped    bool             `json:"stopped"`
	StoppedBy  string           `json:"stopped_by,omitempty"`
	StoppedAt  *time.Time       `json:"stopped_at,omitempty"`
	CreatedAt  time.Time        `json:"created_at"`
	UpdatedAt  time.Time        `json:"updated_at"`
}

// OpsGroupMessage is one durable message posted inside a persistent ops group.
type OpsGroupMessage struct {
	Seq             int64     `json:"seq"`
	ID              string    `json:"id"`
	GroupID         string    `json:"group_id"`
	SenderRole      string    `json:"sender_role"`
	ToRole          string    `json:"to_role,omitempty"`
	Purpose         string    `json:"purpose"`
	Body            string    `json:"body"`
	Mentions        []string  `json:"mentions"`
	DispatchedRoles []string  `json:"dispatched_roles"`
	Hop             int       `json:"hop"`
	NextHop         int       `json:"next_hop"`
	Halted          bool      `json:"halted"`
	HaltReason      string    `json:"halt_reason,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

type OpsGroupUpsertRequest struct {
	ID         string           `json:"id,omitempty"`
	ProjectKey string           `json:"project_key"`
	Title      string           `json:"title,omitempty"`
	Members    []OpsGroupMember `json:"members"`
}

type OpsGroupPostRequest struct {
	GroupID    string `json:"group_id,omitempty"`
	SenderRole string `json:"sender_role"`
	ToRole     string `json:"to_role,omitempty"`
	Purpose    string `json:"purpose"`
	Body       string `json:"body"`
	Hop        int    `json:"hop,omitempty"`
}

type OpsGroupPostResult struct {
	Message         OpsGroupMessage `json:"message"`
	UnknownMentions []string        `json:"unknown_mentions,omitempty"`
	DeliveredLive   []string        `json:"delivered_live,omitempty"`
	HeldOffline     []string        `json:"held_offline,omitempty"`
}

type OpsGroupMessagesResponse struct {
	GroupID    string            `json:"group_id"`
	ProjectKey string            `json:"project_key"`
	Stopped    bool              `json:"stopped"`
	Messages   []OpsGroupMessage `json:"messages"`
	Addressed  []OpsGroupMessage `json:"addressed,omitempty"`
	Context    []OpsGroupMessage `json:"context,omitempty"`
}
