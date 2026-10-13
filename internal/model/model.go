package model

import (
	"context"
	"encoding/json"
	"time"
)

type Summary struct {
	Title string `json:"title"`
	Body string `json:"body"`
}

type Source struct {
	Platform string `json:"platform"`
	Verified bool `json:"verified"`
	Headers map[string]string `json:"headers,omitempty"`
}

type Event struct {
	ID string `json:"id"`
	AppID string `json:"app_id"`
	Type string `json:"type"`
	Channel string `json:"channel,omitempty"`
	DedupKey string `json:"dedup_key,omitempty"`
	MergeKey string `json:"merge_key,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
	ReceivedAt time.Time `json:"received_at"`
	Summary Summary `json:"summary"`
	Data json.RawMessage `json:"data"`
	Source Source `json:"source"`
}

type AgentSettings struct {
	Harness string `json:"harness"`
	Workspace string `json:"workspace"`
	Args []string `json:"args"`
}

type Subscriber struct {
	ID string `json:"id"`
	Kind string `json:"kind"`
	Title string `json:"title"`
	Harness string `json:"harness"`
	Workspace string `json:"workspace"`
	Status string `json:"status"`
	Connected bool `json:"connected"`
	CreatedAt time.Time `json:"created_at"`
	Settings *AgentSettings `json:"settings,omitempty"`
	TriggerID string `json:"trigger_id,omitempty"`
}

type Condition struct {
	Path string `json:"path"`
	Op string `json:"op"`
	Value json.RawMessage `json:"value"`
}

type Subscription struct {
	ID string `json:"id"`
	SessionID string `json:"session_id"`
	AppID string `json:"app_id"`
	Channel string `json:"channel,omitempty"`
	Conditions []Condition `json:"conditions"`
	Notify bool `json:"notify"`
	Behaviors []string `json:"behaviors,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type PersistentRule struct {
	ID string `json:"id"`
	AgentID string `json:"agent_id"`
	AppID string `json:"app_id"`
	Conditions []Condition `json:"conditions"`
	Instruction string `json:"instruction"`
	Enabled bool `json:"enabled"`
	CreatedAt time.Time `json:"created_at"`
	EnabledAt time.Time `json:"enabled_at"`
}

type EventState struct {
	SubscriberID string `json:"subscriber_id"`
	EventID string `json:"event_id"`
	Seen bool `json:"seen"`
	BadgeCleared bool `json:"badge_cleared"`
	NotificationCleared bool `json:"notification_cleared"`
	NotificationReplaced bool `json:"notification_replaced"`
	Notify bool `json:"notify"`
}

type Notification struct {
	ID string `json:"id"`
	EventID string `json:"event_id"`
	AppID string `json:"app_id"`
	Summary Summary `json:"summary"`
	ReceivedAt time.Time `json:"received_at"`
}

type Trigger struct {
	ID string `json:"id"`
	EventID string `json:"event_id"`
	RuleID string `json:"rule_id"`
	AgentID string `json:"agent_id"`
	Settings AgentSettings `json:"settings"`
	Summary Summary `json:"summary"`
	Instruction string `json:"instruction"`
	Status string `json:"status"`
	SessionID string `json:"session_id,omitempty"`
	Error string `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type AppBadge struct {
	App App `json:"app"`
	UnreadCount int `json:"unread_count"`
}

type EventRow struct {
	ID string `json:"id"`
	AppID string `json:"app_id"`
	Type string `json:"type"`
	Summary Summary `json:"summary"`
	ReceivedAt time.Time `json:"received_at"`
	State EventState `json:"state"`
}

type EventPage struct {
	Events []EventRow `json:"events"`
	NextCursor string `json:"next_cursor,omitempty"`
}

type EventDetail struct {
	Event Event `json:"event"`
	State EventState `json:"state"`
	Triggers []Trigger `json:"triggers"`
	BehaviorResults []BehaviorResult `json:"behavior_results"`
}

type ClearRequest struct {
	Target string `json:"target"`
	AppID string `json:"app_id,omitempty"`
	EventID string `json:"event_id,omitempty"`
}

type SendRequest struct {
	Target string `json:"target,omitempty"`
	Channel string `json:"channel,omitempty"`
	Content string `json:"content"`
	Mentions []string `json:"mentions,omitempty"`
	DedupKey string `json:"dedup_key,omitempty"`
}

type Field struct {
	Path string `json:"path"`
	Type string `json:"type"`
	Types []string `json:"types,omitempty"`
	Description string `json:"description"`
	Enum []json.RawMessage `json:"enum,omitempty"`
}

type RuleTemplate struct {
	ID string `json:"id"`
	Title string `json:"title"`
	Parameters []Field `json:"parameters"`
	Conditions []Condition `json:"conditions"`
}

type App struct {
	ID string `json:"id"`
	Name string `json:"name"`
	Icon string `json:"icon,omitempty"`
	PluginID string `json:"plugin_id"`
	Enabled bool `json:"enabled"`
	Schema json.RawMessage `json:"schema"`
	EventTypes []string `json:"event_types"`
	Fields []Field `json:"fields"`
	Templates []RuleTemplate `json:"templates"`
	TitleTemplate string `json:"title_template,omitempty"`
	BodyTemplate string `json:"body_template,omitempty"`
}

type PluginInfo struct {
	ID string `json:"id"`
	Name string `json:"name"`
	Version string `json:"version"`
	ProtocolVersion int `json:"protocol_version"`
	Enabled bool `json:"enabled"`
	Apps []App `json:"apps"`
	Behaviors []string `json:"behaviors"`
	Error string `json:"error,omitempty"`
}

type BehaviorEvent struct {
	Point string `json:"point"`
	SubscriberID string `json:"subscriber_id"`
	BehaviorIDs []string `json:"behavior_ids"`
	Event Event `json:"event"`
	Notification *Notification `json:"notification,omitempty"`
}

type BehaviorResult struct {
	ID string `json:"id"`
	EventID string `json:"event_id"`
	SubscriberID string `json:"subscriber_id"`
	SubscriptionID string `json:"subscription_id"`
	BehaviorID string `json:"behavior_id"`
	Point string `json:"point"`
	Status string `json:"status"`
	Error string `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

type Catalog interface {
	Apps() []App
	Validate(appID string, conditions []Condition) error
	Normalize(appID string, event Event) (Event, error)
	Recognize(context.Context, map[string]string, json.RawMessage) (Event, error)
	Dispatch(context.Context, BehaviorEvent) error
}

type LaunchRequest struct {
	TriggerID string `json:"trigger_id"`
	EventID string `json:"event_id"`
	AgentID string `json:"agent_id"`
	Settings AgentSettings `json:"settings"`
	Summary Summary `json:"summary"`
	Instruction string `json:"instruction"`
}

type LaunchResult struct {
	SessionID string `json:"session_id"`
	SessionFile string `json:"session_file,omitempty"`
	PID int `json:"pid"`
}

type Launcher interface {
	Launch(context.Context, LaunchRequest) (LaunchResult, error)
	Notify(context.Context, string, Notification) error
}
