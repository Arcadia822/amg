package model

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrHistoryGap   = errors.New("history gap: requested events have expired from retention")
)

type AccessContext struct {
	SessionID   string `json:"session_id,omitempty"`
	Token       string `json:"token,omitempty"`
	Management  bool   `json:"management,omitempty"`
	OperationID string `json:"operation_id,omitempty"`
}

type accessContextKey struct{}

func WithAccessContext(ctx context.Context, scope AccessContext) context.Context {
	return context.WithValue(ctx, accessContextKey{}, scope)
}

func AccessContextFrom(ctx context.Context) AccessContext {
	scope, _ := ctx.Value(accessContextKey{}).(AccessContext)
	return scope
}
func WithOperationID(ctx context.Context, opID string) context.Context {
	scope := AccessContextFrom(ctx)
	scope.OperationID = opID
	return WithAccessContext(ctx, scope)
}

type AppAccessRequest struct {
	App       string      `json:"app"`
	Operation string      `json:"operation"`
	Channel   string      `json:"channel,omitempty"`
	Filters   []Condition `json:"filters,omitempty"`
	// Mode is the subscription mode the request is creating, when it creates one
	// (in-session or new-session). An App that authorizes only one lifecycle can
	// therefore refuse the other without Core knowing anything App specific.
	Mode string `json:"mode,omitempty"`
}

type AppAccessScope struct {
	App          string   `json:"app"`
	Channels     []string `json:"channels,omitempty"`
	Unrestricted bool     `json:"unrestricted,omitempty"`
	Retained     bool     `json:"retained,omitempty"`
}

type AppAuthorizer interface {
	AuthorizeApp(ctx context.Context, req AppAccessRequest) (AppAccessScope, error)
}

type AppToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"input_schema"`
}

type AppToolCatalog interface {
	AppTools() []AppToolDefinition
	CallAppTool(ctx context.Context, name string, args json.RawMessage) (any, error)
}

type AppResourceManager interface {
	ManageResource(ctx context.Context, app, resourceID, action string) (any, error)
}

type AppMessageComposer interface {
	ComposeMessage(ctx context.Context, app, sender string, req SendRequest) (Event, error)
}

// AppTargetResolver resolves a SendRequest target address to an App ID.
type AppTargetResolver interface {
	ResolveTargetApp(target string) string
}

type RuntimeDeliveryError struct {
	Dispatched bool
	Err        error
}

func (e RuntimeDeliveryError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return "runtime delivery error"
}

func (e RuntimeDeliveryError) Unwrap() error {
	return e.Err
}

type RuntimeEntry struct {
	Kind    string   `json:"kind"`
	URL     string   `json:"url,omitempty"`
	Command []string `json:"command,omitempty"`
}

type AppResource struct {
	ID        string           `json:"id"`
	Name      string           `json:"name"`
	Channel   string           `json:"channel"`
	OwnerID   string           `json:"owner_id,omitempty"`
	Delivery  ResourceDelivery `json:"delivery"`
	Status    string           `json:"status"`
	CreatedAt time.Time        `json:"created_at"`
}

type ResourceDelivery struct {
	Method      string          `json:"method"`
	Path        string          `json:"path"`
	ContentType string          `json:"content_type"`
	Body        json.RawMessage `json:"body,omitempty"`
}

type Summary struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type Source struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers,omitempty"`
}

type Event struct {
	ID         string          `json:"id"`
	AppID      string          `json:"app_id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel,omitempty"`
	DedupKey   string          `json:"dedup_key,omitempty"`
	MergeKey   string          `json:"merge_key,omitempty"`
	OccurredAt time.Time       `json:"occurred_at"`
	ReceivedAt time.Time       `json:"received_at"`
	Summary    Summary         `json:"summary"`
	Data       json.RawMessage `json:"data"`
	Source     Source          `json:"source"`
}

// AgentSettings is one Agent identity's default launch configuration: the execution
// target a new-session snapshot resolves when the caller names none, and the Harness
// configuration that snapshot is created with. Launch arguments are inherited from
// here rather than accepted from a model.
type AgentSettings struct {
	Runtime   string   `json:"runtime,omitempty"`
	Harness   string   `json:"harness"`
	Workspace string   `json:"workspace"`
	Args      []string `json:"args"`
}

// InheritLaunchSettings fills the fields a launch binding omits from the frozen
// launch it resumes, so a session registered against a managed trigger keeps the
// configuration it was actually started with instead of a live Agent setting. A
// field the binding states explicitly is kept: restating a binding may narrow it,
// never silently replace the launch behind it, and a contradiction stays the
// caller's business to reject.
func InheritLaunchSettings(binding, frozen AgentSettings) AgentSettings {
	inherited := binding
	// Runtime is inherited like every other launch field: an extension or an older
	// caller that omits it must resume the runtime the session was actually started
	// with. A blank binding never falls back to a default execution target.
	if strings.TrimSpace(inherited.Runtime) == "" {
		inherited.Runtime = strings.TrimSpace(frozen.Runtime)
	}
	if strings.TrimSpace(inherited.Harness) == "" {
		inherited.Harness = strings.TrimSpace(frozen.Harness)
	}
	if strings.TrimSpace(inherited.Workspace) == "" {
		inherited.Workspace = strings.TrimSpace(frozen.Workspace)
	}
	if len(inherited.Args) == 0 {
		inherited.Args = frozen.Args
	}
	return inherited
}

type Subscriber struct {
	ID             string         `json:"id"`
	Kind           string         `json:"kind"`
	Title          string         `json:"title"`
	Harness        string         `json:"harness"`
	Workspace      string         `json:"workspace"`
	Status         string         `json:"status"`
	Connected      bool           `json:"connected"`
	CreatedAt      time.Time      `json:"created_at"`
	OwnerID        string         `json:"owner_id,omitempty"`
	LaunchSettings *AgentSettings `json:"launch_settings,omitempty"`
	LaunchBound    bool           `json:"launch_bound,omitempty"`
	Settings       *AgentSettings `json:"settings,omitempty"`
	TriggerID      string         `json:"trigger_id,omitempty"`
}

type Condition struct {
	Path  string          `json:"path"`
	Op    string          `json:"op"`
	Value json.RawMessage `json:"value"`
}

// Subscription modes. An in-session subscription belongs to the session that
// created it and ends with that session; a new-session subscription belongs to a
// stable Agent identity, outlives its creator, and launches one fresh Harness
// session per new matching event.
const (
	SubscriptionModeInSession  = "in-session"
	SubscriptionModeNewSession = "new-session"
)

// NewSessionSetup is the launch snapshot of a new-session subscription: the
// Runtime that owns session creation, the Harness configuration the Runtime is
// asked to create the session with, and the instruction a launched session
// receives. It is stored inside the subscription revision that was in effect when
// an event arrived, so a later Agent settings or plugin manifest change never
// rewrites the execution target of an existing subscription.
type NewSessionSetup struct {
	Runtime     string   `json:"runtime"`
	Harness     string   `json:"harness"`
	Workspace   string   `json:"workspace"`
	Args        []string `json:"args,omitempty"`
	Instruction string   `json:"instruction"`
}

// LaunchBudget caps how many sessions one new-session subscription may start per
// fixed tumbling window. It is frozen into the subscription revision like the
// launch snapshot, so a later edit governs only events received afterwards. A
// subscription that states none resolves to the Core default (10 launches per 1h
// window) when its first revision is written.
//
// A zero Limit means "not stated" and takes the default. The JSON boundary is
// where an omitted limit is still distinguishable from a stated zero, so it is
// also where a stated zero is refused: every entry point (HTTP, CLI, MCP, the
// config file) decodes this shape, and none of them may widen a budget the caller
// meant to narrow.
type LaunchBudget struct {
	Limit  int    `json:"limit"`
	Window string `json:"window"`
}

// MarshalJSON writes only the fields the budget actually states, so an omitted
// limit or window stays omitted across a decode/encode roundtrip: a legal
// request that merely took the documented default is never re-encoded into the
// stated zero the boundary then refuses.
func (b LaunchBudget) MarshalJSON() ([]byte, error) {
	fields := make(map[string]json.RawMessage, 2)
	if b.Limit != 0 {
		fields["limit"] = json.RawMessage(strconv.Itoa(b.Limit))
	}
	if b.Window != "" {
		window, err := json.Marshal(b.Window)
		if err != nil {
			return nil, err
		}
		fields["window"] = window
	}
	return json.Marshal(fields)
}

// UnmarshalJSON decodes the two fields a launch budget may state and refuses
// everything else: an unknown key is a configuration mistake, not a field to
// ignore, a stated limit must be a positive integer instead of a zero that
// would silently become the default, and an explicit null - of either field, or
// of the whole budget at the entries that decode it as one - is a stated
// invalid budget, never an omitted one.
func (b *LaunchBudget) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for key := range fields {
		switch key {
		case "limit", "window":
		default:
			return fmt.Errorf("unknown argument %q", "launch-budget."+key)
		}
	}
	*b = LaunchBudget{}
	if raw, ok := fields["limit"]; ok {
		if string(raw) == "null" {
			return errors.New("launch-budget.limit must be an integer of at least 1, got null")
		}
		if err := json.Unmarshal(raw, &b.Limit); err != nil {
			return fmt.Errorf("launch-budget.limit must be an integer: %w", err)
		}
		if b.Limit < 1 {
			return fmt.Errorf("launch-budget.limit must be at least 1, got %d", b.Limit)
		}
	}
	if raw, ok := fields["window"]; ok {
		if string(raw) == "null" {
			return errors.New("launch-budget.window must be a string, got null")
		}
		if err := json.Unmarshal(raw, &b.Window); err != nil {
			return fmt.Errorf("launch-budget.window must be a string: %w", err)
		}
	}
	return nil
}

// Subscription is the single subscription record for both modes. Mode decides the
// lifecycle and who owns the row: an in-session record is owned by the session
// that created it, a new-session record by a stable Agent identity (never a
// session row). NewSessionSetup is set for new-session records only.
type Subscription struct {
	ID                 string                `json:"id"`
	Mode               string                `json:"mode"`
	OwnerID            string                `json:"owner_id"`
	CreatedBySessionID string                `json:"created_by_session_id,omitempty"`
	App                string                `json:"app"`
	Channel            string                `json:"channel,omitempty"`
	Filters            []Condition           `json:"filters"`
	EnableNotify       bool                  `json:"enable-notify"`
	NewSessionSetup    *NewSessionSetup      `json:"new-session-setup,omitempty"`
	LaunchBudget       *LaunchBudget         `json:"launch-budget,omitempty"`
	Enabled            bool                  `json:"enabled"`
	Behaviors          []string              `json:"behaviors,omitempty"`
	CreatedAt          time.Time             `json:"created_at"`
	DeliveryPolicy     *DeliveryPolicy       `json:"delivery-policy,omitempty"`
	Delivery           *DeliveryBatchSummary `json:"delivery,omitempty"`
}

// SubscriptionRequest is the management and configuration body of one
// subscription. The two booleans are pointers so an omitted field is visibly
// different from an explicit false: enabled defaults to true and enable-notify to
// false. Subscription applies those defaults and yields the stored record.
type SubscriptionRequest struct {
	ID                 string           `json:"id"`
	Mode               string           `json:"mode"`
	OwnerID            string           `json:"owner_id"`
	CreatedBySessionID string           `json:"created_by_session_id"`
	App                string           `json:"app"`
	Channel            string           `json:"channel"`
	Filters            []Condition      `json:"filters"`
	EnableNotify       *bool            `json:"enable-notify"`
	NewSessionSetup    *NewSessionSetup `json:"new-session-setup"`
	LaunchBudget       *LaunchBudget    `json:"launch-budget"`
	Enabled            *bool            `json:"enabled"`
	Behaviors          []string         `json:"behaviors"`
	CreatedAt          time.Time        `json:"created_at"`
	DeliveryPolicy     *DeliveryPolicy  `json:"delivery-policy"`
}

// UnmarshalJSON keeps the management and configuration entries as strict as the
// tool surface: an explicit null launch-budget or delivery-policy is a stated
// invalid value, not an omitted one - a pointer field alone cannot tell the two
// apart - and unknown fields stay refused exactly as the decoding entries always
// refused them.
func (r *SubscriptionRequest) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if raw, ok := fields["launch-budget"]; ok && string(raw) == "null" {
		return errors.New("launch-budget must be a JSON object, got null")
	}
	if raw, ok := fields["delivery-policy"]; ok && string(raw) == "null" {
		return errors.New("delivery-policy must be a JSON object, got null")
	}
	type plain SubscriptionRequest
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var decoded plain
	if err := dec.Decode(&decoded); err != nil {
		return err
	}
	*r = SubscriptionRequest(decoded)
	return nil
}

// Subscription builds the record for this request, applying the documented
// defaults.
func (r SubscriptionRequest) Subscription() Subscription {
	enabled := true
	if r.Enabled != nil {
		enabled = *r.Enabled
	}
	notify := false
	if r.EnableNotify != nil {
		notify = *r.EnableNotify
	}
	return Subscription{
		ID:                 r.ID,
		Mode:               r.Mode,
		OwnerID:            r.OwnerID,
		CreatedBySessionID: r.CreatedBySessionID,
		App:                r.App,
		Channel:            r.Channel,
		Filters:            r.Filters,
		EnableNotify:       notify,
		DeliveryPolicy:     r.DeliveryPolicy,
		NewSessionSetup:    r.NewSessionSetup,
		LaunchBudget:       r.LaunchBudget,
		Enabled:            enabled,
		Behaviors:          r.Behaviors,
		CreatedAt:          r.CreatedAt,
	}
}

type EventState struct {
	SubscriberID         string `json:"subscriber_id"`
	EventID              string `json:"event_id"`
	Seen                 bool   `json:"seen"`
	NotificationCleared  bool   `json:"notification_cleared"`
	NotificationReplaced bool   `json:"notification_replaced"`
	Notify               bool   `json:"notify"`
}

type Notification struct {
	ID         string    `json:"id"`
	EventID    string    `json:"event_id"`
	AppID      string    `json:"app_id"`
	Summary    Summary   `json:"summary"`
	ReceivedAt time.Time `json:"received_at"`
}

type Trigger struct {
	ID      string `json:"id"`
	EventID string `json:"event_id"`
	// SubscriptionID identifies the subscription that selected this event. The
	// storage column keeps its historical name (rule_id), but the public shape
	// identifies a subscription consistently.
	SubscriptionID string `json:"subscription_id"`
	AgentID        string `json:"agent_id"`
	// Runtime identifies the execution target the frozen snapshot selected, and
	// RuntimeRequestID the delivery attempt recorded for this trigger. RuntimeSessionRef
	// and Entry are the Runtime's own session reference and the interaction entry a
	// user opens; neither is an AMG Session ID, which only a Harness registration
	// supplies through SessionID.
	Runtime           string          `json:"runtime,omitempty"`
	RuntimeRequestID  string          `json:"runtime_request_id,omitempty"`
	RuntimeSessionRef string          `json:"runtime_session_ref,omitempty"`
	Entry             json.RawMessage `json:"entry,omitempty"`
	Settings          AgentSettings   `json:"settings"`
	Summary           Summary         `json:"summary"`
	Instruction       string          `json:"instruction"`
	Status            string          `json:"status"`
	SessionID         string          `json:"session_id,omitempty"`
	// BatchID names the aggregation window this trigger stands for; it is empty
	// for a trigger an event started on its own.
	BatchID   string    `json:"batch_id,omitempty"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type AppBadge struct {
	App         App `json:"app"`
	UnreadCount int `json:"unread_count"`
}

type EventRow struct {
	ID         string     `json:"id"`
	AppID      string     `json:"app_id"`
	Type       string     `json:"type"`
	Summary    Summary    `json:"summary"`
	ReceivedAt time.Time  `json:"received_at"`
	State      EventState `json:"state"`
}

type EventPage struct {
	Events     []EventRow `json:"events"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

type EventDetail struct {
	Event           Event            `json:"event"`
	State           EventState       `json:"state"`
	Triggers        []Trigger        `json:"triggers"`
	BehaviorResults []BehaviorResult `json:"behavior_results"`
}

type ClearRequest struct {
	Target  string `json:"target"`
	AppID   string `json:"app_id,omitempty"`
	EventID string `json:"event_id,omitempty"`
}

type SendRequest struct {
	Format  string          `json:"format"`
	Target  string          `json:"target"`
	Title   string          `json:"title,omitempty"`
	Content string          `json:"content"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type Field struct {
	Path        string            `json:"path"`
	Type        string            `json:"type"`
	Types       []string          `json:"types,omitempty"`
	Description string            `json:"description"`
	Enum        []json.RawMessage `json:"enum,omitempty"`
}

type RuleTemplate struct {
	ID         string      `json:"id"`
	Title      string      `json:"title"`
	Parameters []Field     `json:"parameters"`
	Conditions []Condition `json:"conditions"`
}

type App struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	Icon            string          `json:"icon,omitempty"`
	PluginID        string          `json:"plugin_id"`
	Enabled         bool            `json:"enabled"`
	Protected       bool            `json:"protected,omitempty"`
	RetainedHistory bool            `json:"retained_history,omitempty"`
	Schema          json.RawMessage `json:"schema"`
	EventTypes      []string        `json:"event_types"`
	Fields          []Field         `json:"fields"`
	Templates       []RuleTemplate  `json:"templates"`
	TitleTemplate   string          `json:"title_template,omitempty"`
	BodyTemplate    string          `json:"body_template,omitempty"`
	Resources       []AppResource   `json:"resources,omitempty"`
}

type PluginInfo struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	Version         string   `json:"version"`
	ProtocolVersion int      `json:"protocol_version"`
	Enabled         bool     `json:"enabled"`
	Apps            []App    `json:"apps"`
	Behaviors       []string `json:"behaviors"`
	Error           string   `json:"error,omitempty"`
}

type BehaviorEvent struct {
	Point        string        `json:"point"`
	SubscriberID string        `json:"subscriber_id"`
	BehaviorIDs  []string      `json:"behavior_ids"`
	Event        Event         `json:"event"`
	Notification *Notification `json:"notification,omitempty"`
}

type BehaviorResult struct {
	ID             string     `json:"id"`
	EventID        string     `json:"event_id"`
	SubscriberID   string     `json:"subscriber_id"`
	SubscriptionID string     `json:"subscription_id"`
	BehaviorID     string     `json:"behavior_id"`
	Point          string     `json:"point"`
	Status         string     `json:"status"`
	Error          string     `json:"error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

type Catalog interface {
	Apps() []App
	Validate(appID string, conditions []Condition) error
	Normalize(appID string, event Event) (Event, error)
	Recognize(context.Context, map[string]string, json.RawMessage) (Event, error)
	Dispatch(context.Context, BehaviorEvent) error
}

// RuntimeSpec is one discoverable execution target declared by a plugin. Enabled
// is a registration fact; Online and LastHeartbeatAt come only from the runtime
// status probe and are never inferred from, or written into, session or trigger
// state. Harnesses lists the Harness identifiers the Runtime accepts; an empty list
// accepts any harness the caller names.
type RuntimeSpec struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	PluginID        string     `json:"plugin_id,omitempty"`
	Harnesses       []string   `json:"harnesses,omitempty"`
	Description     string     `json:"description,omitempty"`
	Enabled         bool       `json:"enabled"`
	Online          bool       `json:"online"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	Error           string     `json:"error,omitempty"`
}

// RuntimeEvent is the event summary a creation request carries. It never carries
// the original body: a created session reads that through the ordinary event read
// path so the gateway keeps one source of truth for the payload.
type RuntimeEvent struct {
	ID         string    `json:"id"`
	AppID      string    `json:"app_id"`
	Type       string    `json:"type"`
	Channel    string    `json:"channel,omitempty"`
	Summary    Summary   `json:"summary"`
	ReceivedAt time.Time `json:"received_at"`
}

// RuntimeCreateRequest is the exact delivery body AMG sends to a Runtime to create
// one interactive session. RequestID and TriggerID are the stable correlation
// identifiers; GatewayURL lets the created session register itself the ordinary way.
type RuntimeCreateRequest struct {
	RequestID   string       `json:"request_id"`
	TriggerID   string       `json:"trigger_id"`
	Runtime     string       `json:"runtime"`
	Harness     string       `json:"harness"`
	Workspace   string       `json:"workspace"`
	Args        []string     `json:"args,omitempty"`
	Instruction string       `json:"instruction"`
	GatewayURL  string       `json:"gateway_url"`
	Event       RuntimeEvent `json:"event"`
}

// Runtime creation outcomes. A created result names the Runtime's own session and
// the entry a user opens; it is a creation receipt, never proof of a started
// session, which only a Harness registration against the trigger id establishes.
const (
	RuntimeStatusCreated  = "created"
	RuntimeStatusRejected = "rejected"
	RuntimeStatusUnknown  = "unknown"
)

// RuntimeCreateResult is a Runtime's answer to one creation request.
type RuntimeCreateResult struct {
	Status     string          `json:"status"`
	SessionRef string          `json:"session_ref,omitempty"`
	Entry      json.RawMessage `json:"entry,omitempty"`
	Error      string          `json:"error,omitempty"`
}

type RuntimeDirectory interface {
	Runtime(id string) (RuntimeSpec, bool)
	Runtimes() []RuntimeSpec
	CreateRuntimeSession(ctx context.Context, req RuntimeCreateRequest) (RuntimeCreateResult, error)
	RuntimeRequestStatus(ctx context.Context, runtimeID, requestID string) (RuntimeCreateResult, error)
}
