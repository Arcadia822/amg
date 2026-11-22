package model

import "time"

// Owner mail hold status values for persisted frames captured when a persistent
// role's session detaches, expires, or ends with unconsumed mail.
const (
	MailHoldStatusHeld      = "held"
	MailHoldStatusDelivered = "delivered"
	MailHoldStatusExpired   = "expired"
	MailHoldStatusEvicted   = "evicted"
)

// MailHoldRecord is one durably held endpoint frame bound to a persistent owner.
type MailHoldRecord struct {
	ID                 string     `json:"id"`
	OwnerID            string     `json:"owner_id"`
	SourceSessionID    string     `json:"source_session_id"`
	EventID            string     `json:"event_id"`
	AppID              string     `json:"app_id"`
	FrameKind          string     `json:"frame_kind"`
	Reason             string     `json:"reason"`
	Status             string     `json:"status"`
	HeldAt             time.Time  `json:"held_at"`
	ExpiresAt          time.Time  `json:"expires_at"`
	DeliveredSessionID string     `json:"delivered_session_id,omitempty"`
	DeliveredAt        *time.Time `json:"delivered_at,omitempty"`
}
