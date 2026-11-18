package model

import (
	"encoding/json"
	"time"
)

// Endpoint frame kinds. A frame is a live signal, never a replayed log.
const (
	EndpointFrameNotification = "notification"
	EndpointFrameTaskMessage  = "task_message"
	EndpointFrameHeartbeat    = "heartbeat"
	EndpointFrameControl      = "control"
)

// EndpointFrame is one live frame pushed to a Session's notification endpoint.
// Exactly one payload is set. The frame name is the SSE event name.
type EndpointFrame struct {
	Kind         string              `json:"kind"`
	Notification *Notification       `json:"notification,omitempty"`
	TaskMessage  *TaskMessageFrame   `json:"task_message,omitempty"`
	Heartbeat    *EndpointHeartbeat  `json:"heartbeat,omitempty"`
	Control      *TaskControlPayload `json:"control,omitempty"`
	// DeliveryEventIDs is every event a notification frame carries - the whole
	// closed window, not only the representative the summary names. It is
	// transport metadata and is never serialized: the harness receives the
	// notification, while the receipt the transport writes after (or about to
	// make) the frame visible covers each member.
	DeliveryEventIDs []string `json:"-"`
}

// TaskMessageFrame is the full-content amg.task.message.v1 frame a recipient
// Harness injects into the conversation. It carries the original content, so a
// Harness never has to open the Event to see the message.
type TaskMessageFrame struct {
	Format  string          `json:"format"`
	EventID string          `json:"event_id"`
	TaskID  string          `json:"task_id"`
	From    string          `json:"from"`
	ReplyTo string          `json:"reply_to"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// TaskControlPayload is the ephemeral cooperative-cancellation payload.
type TaskControlPayload struct {
	Format string `json:"format"`
	TaskID string `json:"task_id"`
	Kind   string `json:"kind"`
}

// EndpointHeartbeat carries the current endpoint generation and the one-use
// challenge the Harness must acknowledge to renew its lease.
type EndpointHeartbeat struct {
	Generation     string    `json:"generation"`
	ChallengeID    string    `json:"challenge_id"`
	ExpiresAt      time.Time `json:"expires_at"`
	LeaseSeconds   int       `json:"lease_seconds"`
	ChallengeEvery int       `json:"challenge_every_seconds"`
}

// TaskMessageFormat is the versioned wire format of a full task message.
const TaskMessageFormat = "amg.task.message.v1"
