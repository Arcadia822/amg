package model

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// DMPeerKind identifies whether a DM endpoint is bound to a persistent owner
// (stable Agent identity) or a single concrete session.
type DMPeerKind string

const (
	DMPeerKindOwner   DMPeerKind = "owner"
	DMPeerKindSession DMPeerKind = "session"
)

// DMStatus represents the lifecycle state of a 1v1 DM conversation.
type DMStatus string

const (
	DMStatusActive DMStatus = "active"
	DMStatusClosed DMStatus = "closed"
)

// DMDeliveryState records the delivery outcome of one DM message.
type DMDeliveryState string

const (
	DMDeliveryLive        DMDeliveryState = "live"
	DMDeliveryHeld        DMDeliveryState = "held"
	DMDeliveryUndelivered DMDeliveryState = "undelivered"
	DMDeliveryStopped     DMDeliveryState = "stopped"
)

// DMPeer identifies one participant of an immutable 2-party DM.
type DMPeer struct {
	Kind DMPeerKind `json:"kind"`
	ID   string     `json:"id"`
}

// Key returns the typed peer identifier formatted as "<kind>:<id>".
func (p DMPeer) Key() string {
	return string(p.Kind) + ":" + p.ID
}

func normalizeDMPeer(p DMPeer) (DMPeer, error) {
	kind := DMPeerKind(strings.ToLower(strings.TrimSpace(string(p.Kind))))
	switch kind {
	case DMPeerKindOwner, DMPeerKindSession:
	default:
		return DMPeer{}, fmt.Errorf("unsupported dm peer kind %q (expected owner|session)", p.Kind)
	}
	id := strings.TrimSpace(p.ID)
	if id == "" {
		return DMPeer{}, errors.New("dm peer id is required")
	}
	if strings.HasPrefix(strings.ToLower(id), "superseded:") {
		return DMPeer{}, fmt.Errorf("dm peer id %q uses a reserved prefix", id)
	}
	if strings.ContainsRune(id, '|') {
		return DMPeer{}, fmt.Errorf("dm peer id %q cannot contain '|'", id)
	}
	for _, r := range id {
		if r <= 0x20 || r == 0x7f {
			return DMPeer{}, fmt.Errorf("dm peer id %q cannot contain whitespace or control characters", id)
		}
	}
	return DMPeer{Kind: kind, ID: id}, nil
}

// CanonicalDMPairKey normalizes two DM peers, rejects self-DMs, sorts them
// deterministically, and returns "<kind>:<id>|<kind>:<id>" along with the
// sorted peer pair.
func CanonicalDMPairKey(a, b DMPeer) (string, DMPeer, DMPeer, error) {
	na, err := normalizeDMPeer(a)
	if err != nil {
		return "", DMPeer{}, DMPeer{}, fmt.Errorf("invalid peer_a: %w", err)
	}
	nb, err := normalizeDMPeer(b)
	if err != nil {
		return "", DMPeer{}, DMPeer{}, fmt.Errorf("invalid peer_b: %w", err)
	}
	if na.Kind == nb.Kind && na.ID == nb.ID {
		return "", DMPeer{}, DMPeer{}, fmt.Errorf("self-DM is not allowed for %s", na.Key())
	}
	ka := na.Key()
	kb := nb.Key()
	if ka > kb {
		na, nb = nb, na
		ka, kb = kb, ka
	}
	return ka + "|" + kb, na, nb, nil
}

// DM represents a durable 1v1 companion conversation between exactly two peers.
type DM struct {
	ID               string         `json:"id"`
	PairKey          string         `json:"pair_key"`
	PeerA            DMPeer         `json:"peer_a"`
	PeerB            DMPeer         `json:"peer_b"`
	Title            string         `json:"title,omitempty"`
	Status           DMStatus       `json:"status"`
	Stopped          bool           `json:"stopped"`
	StoppedBy        string         `json:"stopped_by,omitempty"`
	StoppedAt        *time.Time     `json:"stopped_at,omitempty"`
	CreatedByOwner   string         `json:"created_by_owner,omitempty"`
	CreatedBySession string         `json:"created_by_session,omitempty"`
	ClosedBy         string         `json:"closed_by,omitempty"`
	CloseReason      string         `json:"close_reason,omitempty"`
	ClosedAt         *time.Time     `json:"closed_at,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

// DMMessage is one durable chronological message inside a DM.
type DMMessage struct {
	Seq             int64           `json:"seq"`
	ID              string          `json:"id"`
	DMID            string          `json:"dm_id"`
	SenderKind      string          `json:"sender_kind"`
	SenderID        string          `json:"sender_id"`
	SenderSessionID string          `json:"sender_session_id,omitempty"`
	Body            string          `json:"body"`
	Metadata        map[string]any  `json:"metadata,omitempty"`
	OperationID     string          `json:"operation_id,omitempty"`
	DeliveryState   DMDeliveryState `json:"delivery_state"`
	CreatedAt       time.Time       `json:"created_at"`
}

// DMOpenRequest opens or reuses the active DM for a canonical 2-party pair.
type DMOpenRequest struct {
	ID               string         `json:"id,omitempty"`
	PeerA            DMPeer         `json:"peer_a"`
	PeerB            DMPeer         `json:"peer_b"`
	Title            string         `json:"title,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedByOwner   string         `json:"-"`
	CreatedBySession string         `json:"-"`
}

// DMSendRequest posts a message into an existing DM or opens-and-sends to a peer.
type DMSendRequest struct {
	DMID            string         `json:"dm_id,omitempty"`
	Peer            string         `json:"peer,omitempty"`
	SenderKind      string         `json:"sender_kind,omitempty"`
	SenderID        string         `json:"sender_id,omitempty"`
	SenderSessionID string         `json:"-"`
	Body            string         `json:"body"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	OperationID     string         `json:"operation_id,omitempty"`
	BypassStop      bool           `json:"-"`
}

// DMCloseRequest closes an active DM while preserving its message history.
type DMCloseRequest struct {
	DMID     string `json:"dm_id,omitempty"`
	Reason   string `json:"reason,omitempty"`
	ClosedBy string `json:"-"`
}

// DMListFilter filters DMs returned by ListDMs.
type DMListFilter struct {
	Status string
	Peer   string
}

// DMMessagesResponse returns chronological messages of a DM.
type DMMessagesResponse struct {
	DMID     string      `json:"dm_id"`
	PairKey  string      `json:"pair_key"`
	Status   DMStatus    `json:"status"`
	Stopped  bool        `json:"stopped"`
	Messages []DMMessage `json:"messages"`
}
