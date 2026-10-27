package model

import "time"

// OperationReceipt is one transport operation's persistent admission fact: the
// earliest event Core admitted under that caller identity inside the retention
// window the answer is authoritative for. It carries admission metadata only and
// never the stored payload, so a publisher that lost its response can prove
// whether the send reached Core without receiving an event it may not read.
// Matches reports how many events sit under the same identity (a caller reusing
// one operation ID for different targets); Found is true when at least one did.
// RetentionSeconds is the window the not-found answer is authoritative for: a
// first attempt older than it cannot be verified by Core any more.
type OperationReceipt struct {
	Found            bool      `json:"found"`
	EventID          string    `json:"event_id,omitempty"`
	AppID            string    `json:"app_id,omitempty"`
	Type             string    `json:"type,omitempty"`
	Channel          string    `json:"channel,omitempty"`
	ReceivedAt       time.Time `json:"received_at,omitzero"`
	Matches          int       `json:"matches"`
	RetentionSeconds int64     `json:"retention_seconds"`
}
