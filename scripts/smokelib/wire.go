package smokelib

import (
	"encoding/json"
	"time"
)

// ---------------------------------------------------------------------------
// wire types (mirror of the public API, no internal imports)
// ---------------------------------------------------------------------------

type wireCondition struct {
	Path  string          `json:"path"`
	Op    string          `json:"op"`
	Value json.RawMessage `json:"value"`
}

type wireSummary struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type wireSource struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers"`
}

type wireEvent struct {
	ID         string          `json:"id"`
	AppID      string          `json:"app_id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel"`
	DedupKey   string          `json:"dedup_key"`
	MergeKey   string          `json:"merge_key"`
	Summary    wireSummary     `json:"summary"`
	Data       json.RawMessage `json:"data"`
	Source     wireSource      `json:"source"`
	ReplyTo    string          `json:"reply_to"`
	ReceivedAt time.Time       `json:"received_at"`
}

type wireState struct {
	SubscriberID         string `json:"subscriber_id"`
	EventID              string `json:"event_id"`
	Seen                 bool   `json:"seen"`
	NotificationCleared  bool   `json:"notification_cleared"`
	NotificationReplaced bool   `json:"notification_replaced"`
	Notify               bool   `json:"notify"`
}

type wireEventRow struct {
	ID         string      `json:"id"`
	AppID      string      `json:"app_id"`
	Type       string      `json:"type"`
	Channel    string      `json:"channel"`
	Summary    wireSummary `json:"summary"`
	ReceivedAt time.Time   `json:"received_at"`
	State      wireState   `json:"state"`
}

type wireEventPage struct {
	Events     []wireEventRow `json:"events"`
	NextCursor string         `json:"next_cursor"`
}

type wireNotification struct {
	ID      string      `json:"id"`
	EventID string      `json:"event_id"`
	AppID   string      `json:"app_id"`
	Summary wireSummary `json:"summary"`
}

type wireTrigger struct {
	ID             string `json:"id"`
	EventID        string `json:"event_id"`
	SubscriptionID string `json:"subscription_id"`
	OwnerID        string `json:"owner_id"`
	AgentID        string `json:"agent_id"`
	Status         string `json:"status"`
	SessionID      string `json:"session_id"`
	Error          string `json:"error"`
	Instruction    string `json:"instruction"`
	// The delivery facts of the Runtime that created the session: which target
	// was asked, the stable delivery id, the Runtime-side reference and the
	// user-facing entry it returned.
	Runtime           string          `json:"runtime"`
	RuntimeRequestID  string          `json:"runtime_request_id"`
	RuntimeSessionRef string          `json:"runtime_session_ref"`
	Entry             json.RawMessage `json:"entry"`
}

type wireDetail struct {
	Event           wireEvent            `json:"event"`
	State           wireState            `json:"state"`
	Triggers        []wireTrigger        `json:"triggers"`
	BehaviorResults []wireBehaviorResult `json:"behavior_results"`
}

// wireBehaviorResult mirrors the read-only downstream behavior outcome that the
// gateway records per subscriber and event.
type wireBehaviorResult struct {
	ID             string `json:"id"`
	EventID        string `json:"event_id"`
	SubscriberID   string `json:"subscriber_id"`
	SubscriptionID string `json:"subscription_id"`
	BehaviorID     string `json:"behavior_id"`
	Point          string `json:"point"`
	Status         string `json:"status"`
	Error          string `json:"error"`
}

type wireAppBadge struct {
	App         wireApp `json:"app"`
	UnreadCount int     `json:"unread_count"`
}

type wireApp struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	PluginID   string          `json:"plugin_id"`
	Enabled    bool            `json:"enabled"`
	Schema     json.RawMessage `json:"schema"`
	EventTypes []string        `json:"event_types"`
	Fields     []wireField     `json:"fields"`
	Templates  []wireTemplate  `json:"templates"`
	Delivery   struct {
		Modes         []string `json:"modes"`
		DefaultMode   string   `json:"default_mode"`
		DefaultNotify bool     `json:"default_notify"`
	} `json:"delivery"`
}

type wireField struct {
	Path        string            `json:"path"`
	Type        string            `json:"type"`
	Description string            `json:"description"`
	Enum        []json.RawMessage `json:"enum"`
}

type wireTemplate struct {
	ID         string          `json:"id"`
	Title      string          `json:"title"`
	Parameters []wireField     `json:"parameters"`
	Conditions []wireCondition `json:"conditions"`
}

type wirePlugin struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	Enabled   bool      `json:"enabled"`
	Error     string    `json:"error"`
	Apps      []wireApp `json:"apps"`
	Behaviors []string  `json:"behaviors"`
}

type wireSubscriber struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	Connected bool   `json:"connected"`
	// OwnerID is the resolved stable identity when the gateway exposes it.
	OwnerID string `json:"owner_id"`
}

// wireSetup is the new-session launch snapshot: the selected Runtime that owns
// session creation plus the resolved harness/workspace/instruction, plus
// inherited args when the existing configuration supplied them (args are never
// a new model input field).
type wireSetup struct {
	Runtime     string   `json:"runtime"`
	Harness     string   `json:"harness"`
	Workspace   string   `json:"workspace"`
	Instruction string   `json:"instruction"`
	Args        []string `json:"args"`
}

// wireSubscription is the single unified subscription record for both modes.
// It replaces the legacy session subscription (session_id/app_id/conditions/
// notify) and the standalone persistent rule wire type.
type wireSubscription struct {
	ID                 string          `json:"id"`
	Mode               string          `json:"mode"`
	OwnerID            string          `json:"owner_id"`
	CreatedBySessionID string          `json:"created_by_session_id"`
	App                string          `json:"app"`
	Channel            string          `json:"channel"`
	Filters            []wireCondition `json:"filters"`
	EnableNotify       bool            `json:"enable-notify"`
	Once               bool            `json:"once"`
	Deadline           string          `json:"deadline"`
	NewSessionSetup    *wireSetup      `json:"new-session-setup"`
	Enabled            bool            `json:"enabled"`
	Behaviors          []string        `json:"behaviors"`
	CreatedAt          time.Time       `json:"created_at"`
	Status             string          `json:"status"`
	ExpiredAt          string          `json:"expired_at"`
	TerminatedAt       string          `json:"terminated_at"`
	TerminalEventID    string          `json:"terminal_event_id"`
}

type wireValidate struct {
	Valid      bool            `json:"valid"`
	Conditions []wireCondition `json:"conditions"`
}

type wireOpen struct {
	EventID    string    `json:"event_id"`
	State      wireState `json:"state"`
	Content    string    `json:"content"`
	Offset     int       `json:"offset"`
	TotalChars int       `json:"total_chars"`
	HasMore    bool      `json:"has_more"`
	NextOffset *int      `json:"next_offset"`
}

// wireSubscriptions is the existing UI read route body. It carries only the
// unified records: the legacy persistent_rules split is gone.
type wireSubscriptions struct {
	Subscriptions []wireSubscription `json:"subscriptions"`
}
