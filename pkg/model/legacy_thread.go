package model

// LegacyThreadIsolationDoc contains deny-only records. It never assigns an
// unattributed conversation to a resource or owner and has no expiry.
const LegacyThreadIsolationDoc DocName = "legacy-thread-isolation"

type LegacyThreadDenial struct {
	LaneID          string `json:"lane_id"`
	SessionID       string `json:"session_id"`
	Channel         string `json:"channel"`
	ChatID          string `json:"chat_id"`
	ThreadID        string `json:"thread_id"`
	RootMessageID   string `json:"root_message_id"`
	ThreadMessageID string `json:"thread_message_id"`
	LaneHash        string `json:"lane_hash"`
}

type LegacyThreadIsolation struct {
	Version int                           `json:"version"`
	Threads map[string]LegacyThreadDenial `json:"threads"`
}
