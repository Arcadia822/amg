package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// AppAccessCaller is the registration fact Core resolves for the session making
// one access request: the identity an App needs to decide addresses derived from
// registration (an implicit session or agent address) without Core ever learning
// the App's own address rules. RuleChannels are the canonical channels of the
// caller's active in-session rules for this App, so an App can require a rule
// without reading Core's tables.
type AppAccessCaller struct {
	SessionID    string   `json:"session_id,omitempty"`
	OwnerID      string   `json:"owner_id,omitempty"`
	Registered   bool     `json:"registered,omitempty"`
	RuleChannels []string `json:"rule_channels,omitempty"`
}

// SameOwnerSessions is the owner relation an authorized scope may carry: the
// default session addresses of every session registered under Owner except
// Caller. Core evaluates it as a general owner-relation fact instead of a
// materialized sibling list, so same-owner history inside the retention window
// is never silently capped by a bound.
type SameOwnerSessions struct {
	Owner  string `json:"owner"`
	Caller string `json:"caller"`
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
	// SameOwnerSessionChannel is filled by Core for a read of one Channel: it
	// reports that the Channel is the default session address of a session this
	// caller's owner registered, other than the caller itself. Core resolves it
	// from the owner relation in SQL, so a known older address inside retention
	// is authorized by fact instead of a bounded list of newer siblings.
	SameOwnerSessionChannel bool `json:"same_owner_session_channel,omitempty"`
	// Caller is filled by Core from the registered session behind this request;
	// a caller the gateway never registered arrives with Registered false.
	Caller AppAccessCaller `json:"caller,omitempty"`
}

type AppAccessScope struct {
	App          string   `json:"app"`
	Channels     []string `json:"channels,omitempty"`
	Unrestricted bool     `json:"unrestricted,omitempty"`
	Retained     bool     `json:"retained,omitempty"`
	// SameOwnerSessions extends Channels to the session addresses the owner
	// relation resolves; an empty Owner carries no such history.
	SameOwnerSessions SameOwnerSessions `json:"same_owner_sessions"`
}

type AppAuthorizer interface {
	AuthorizeApp(ctx context.Context, req AppAccessRequest) (AppAccessScope, error)
}

type AppToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"input_schema"`
	// App is the App that owns this tool. The catalog fills it at discovery time;
	// it is never part of the served definition and never supplied by a model.
	App string `json:"-"`
}

type AppToolCatalog interface {
	AppTools() []AppToolDefinition
	CallAppTool(ctx context.Context, call AppToolCall, args json.RawMessage) (any, error)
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
	ID       string `json:"id"`
	AppID    string `json:"app_id"`
	Type     string `json:"type"`
	Channel  string `json:"channel,omitempty"`
	DedupKey string `json:"dedup_key,omitempty"`
	MergeKey string `json:"merge_key,omitempty"`
	// CorrelationID links a reply or receipt back to the request it answers; it is
	// filled by the tools that own that relationship (Task, amg_ask), never by a
	// message sender.
	CorrelationID string `json:"correlation_id,omitempty"`
	// ReplyTo is the address an answer reaches the sender at. Core stamps it from
	// the registered sending session, so a model can never claim another sender's
	// reply address.
	ReplyTo    string          `json:"reply_to,omitempty"`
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

// Session lifecycle fact kinds. A registered fact is recorded once, when a
// session row is first created; an ended fact is recorded once, when an explicit
// end is committed. A reconnect, a dropped connection, an idle session and a hub
// restart are none of these: no code guesses an end.
const (
	SessionEventRegistered = "registered"
	SessionEventEnded      = "ended"
)

// SessionFact is the persisted lifecycle fact of one session: its stable
// identity, the trigger that launched it when one did, and its explicit end when
// one has been recorded. It carries no credential, transport or storage detail.
// Core is the only writer; an App observes the fact and never keeps its own copy
// as the source of truth.
type SessionFact struct {
	SessionID    string     `json:"session_id"`
	TriggerID    string     `json:"trigger_id,omitempty"`
	OwnerID      string     `json:"owner_id,omitempty"`
	Title        string     `json:"title,omitempty"`
	Harness      string     `json:"harness,omitempty"`
	Workspace    string     `json:"workspace,omitempty"`
	Status       string     `json:"status"`
	RegisteredAt time.Time  `json:"registered_at"`
	EndedAt      *time.Time `json:"ended_at,omitempty"`
}

// SessionFactUpdate is one committed lifecycle transition, delivered on the
// fact subscription channel of an App. It is a notification value, not a
// reliable log entry: delivery may be dropped when a subscriber stalls, and
// SessionFact/SessionFacts is the source of truth an App reconciles from.
type SessionFactUpdate struct {
	Event string      `json:"event"`
	Fact  SessionFact `json:"fact"`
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

// Subscription is the single subscription record for both modes. Mode decides the
// lifecycle and who owns the row: an in-session record is owned by the session
// that created it, a new-session record by a stable Agent identity (never a
// session row). NewSessionSetup is set for new-session records only.
type Subscription struct {
	ID                 string `json:"id"`
	Mode               string `json:"mode"`
	OwnerID            string `json:"owner_id"`
	CreatedBySessionID string `json:"created_by_session_id,omitempty"`
	// CreatedByApp is the App that created this subscription on its caller's
	// behalf. It is always an App ID, never a plugin ID, and only the App scope
	// sets it: a request can restate neither it nor the owner.
	CreatedByApp    string           `json:"created_by_app,omitempty"`
	App             string           `json:"app"`
	Channel         string           `json:"channel,omitempty"`
	Filters         []Condition      `json:"filters"`
	EnableNotify    bool             `json:"enable-notify"`
	ExplicitNotify  *bool            `json:"-"`
	NewSessionSetup *NewSessionSetup `json:"new-session-setup,omitempty"`
	Enabled         bool             `json:"enabled"`
	Behaviors       []string         `json:"behaviors,omitempty"`
	CreatedAt       time.Time        `json:"created_at"`
}

// SubscriptionRequest is the management and configuration body of one
// subscription. The two booleans are pointers so an omitted field is visibly
// different from an explicit false: enabled defaults to true and enable-notify to
// false. Subscription applies those defaults and yields the stored record.
type SubscriptionRequest struct {
	ID                 string `json:"id"`
	Mode               string `json:"mode"`
	OwnerID            string `json:"owner_id"`
	CreatedBySessionID string `json:"created_by_session_id"`
	// CreatedByApp is bound by the App scope, never decoded from a request.
	CreatedByApp    string           `json:"-"`
	App             string           `json:"app"`
	Channel         string           `json:"channel"`
	Filters         []Condition      `json:"filters"`
	EnableNotify    *bool            `json:"enable-notify"`
	NewSessionSetup *NewSessionSetup `json:"new-session-setup"`
	Enabled         *bool            `json:"enabled"`
	Behaviors       []string         `json:"behaviors"`
	CreatedAt       time.Time        `json:"created_at"`
}

// Subscription builds the record for this request, applying the documented
// defaults. Enable-notify is carried through ExplicitNotify so an omitted field
// stays distinguishable from an explicit false and Core can apply the App's
// declared default only to omitted values.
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
		CreatedByApp:       r.CreatedByApp,
		App:                r.App,
		Channel:            r.Channel,
		Filters:            r.Filters,
		EnableNotify:       notify,
		ExplicitNotify:     r.EnableNotify,
		NewSessionSetup:    r.NewSessionSetup,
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
	Error             string          `json:"error,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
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

// AppDelivery declares an App's supported subscription delivery lifecycles, its
// default mode and notification preference, and any per-event-type restrictions.
type AppDelivery struct {
	Modes         []string            `json:"modes"`
	DefaultMode   string              `json:"default_mode"`
	DefaultNotify bool                `json:"default_notify"`
	ByEventType   map[string][]string `json:"by_event_type,omitempty"`
}

// SupportedModes returns the modes supported for a specific event type,
// or the overall Modes if the event type has no specific restriction.
func (d AppDelivery) SupportedModes(eventType string) []string {
	if len(d.ByEventType) > 0 && eventType != "" {
		if modes, ok := d.ByEventType[eventType]; ok && len(modes) > 0 {
			return modes
		}
	}
	return d.Modes
}

// SupportsMode reports whether the given mode is supported for eventType.
// If eventType is empty, it checks against overall Modes.
func (d AppDelivery) SupportsMode(mode string, eventType string) bool {
	modes := d.SupportedModes(eventType)
	for _, m := range modes {
		if m == mode {
			return true
		}
	}
	return false
}

// ExtractSelectedEventTypes returns all event types pinned by type conditions
// (eq or in). Returns nil if no type filter is present.
func ExtractSelectedEventTypes(filters []Condition) []string {
	var types []string
	for _, cond := range filters {
		if cond.Path != "type" {
			continue
		}
		switch cond.Op {
		case "eq":
			var s string
			if json.Unmarshal(cond.Value, &s) == nil && s != "" {
				types = append(types, s)
			}
		case "in":
			var arr []string
			if json.Unmarshal(cond.Value, &arr) == nil {
				for _, s := range arr {
					if s != "" {
						types = append(types, s)
					}
				}
			}
		}
	}
	return types
}

type App struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	Icon            string `json:"icon,omitempty"`
	PluginID        string `json:"plugin_id"`
	Enabled         bool   `json:"enabled"`
	Protected       bool   `json:"protected,omitempty"`
	RetainedHistory bool   `json:"retained_history,omitempty"`
	// Ask declares the channel's question capability: the App accepts questions
	// from Core's ask tool and emits exactly that answer event type back. Only a
	// channel App declares it; Core refuses every other App.
	Ask           *AppAsk         `json:"ask,omitempty"`
	Delivery      AppDelivery     `json:"delivery"`
	Schema        json.RawMessage `json:"schema"`
	EventTypes    []string        `json:"event_types"`
	Fields        []Field         `json:"fields"`
	Templates     []RuleTemplate  `json:"templates"`
	TitleTemplate string          `json:"title_template,omitempty"`
	BodyTemplate  string          `json:"body_template,omitempty"`
	Resources     []AppResource   `json:"resources,omitempty"`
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

// App document storage (FAC-56). The persistent engine behind DocumentStore is
// Core's own; an App sees only this interface, bound to its namespace by the host.

// DocName is one document's name inside a single App's storage namespace. The
// namespace itself is bound by the host, so a caller never passes an App ID or a
// path alongside it.
type DocName string

// DocRevision is the Core-assigned version of one document. Revision and payload
// are versioned together in one persistence envelope, and each successful Commit
// advances the revision by one.
type DocRevision uint64

// RevisionAbsent is the revision of a document that does not exist: what Read
// returns for a missing document, and the expected value that makes Commit a
// creation.
const RevisionAbsent DocRevision = 0

// MaxDocBytes bounds one document's payload. A larger payload is refused before
// anything is written, so the limit is a contract a caller can check rather than
// a failure discovered mid-commit.
const MaxDocBytes = 1 << 20

// Typed storage errors. ErrDocConflict is the normal outcome of a concurrent
// Commit, not a fault. ErrDocCorrupt fails closed on unreadable state.
// ErrDocUnknown reports a commit whose on-disk result must be confirmed by
// re-reading after a reopen; ErrDocUnavailable reports a store that could not
// write.
var (
	ErrDocConflict    = errors.New("document revision conflict")
	ErrDocCorrupt     = errors.New("document content unreadable")
	ErrDocUnknown     = errors.New("document commit result unknown")
	ErrDocUnavailable = errors.New("document store unavailable")
	ErrDocInvalid     = errors.New("invalid document request")
)

// DocConflictError carries the revision the store actually holds, so a caller
// re-reads and retries with a fresh revision instead of replaying a stale one.
type DocConflictError struct {
	Doc      DocName
	Expected DocRevision
	Actual   DocRevision
}

func (e *DocConflictError) Error() string {
	return fmt.Sprintf("document %q: revision conflict (expected %d, actual %d)", e.Doc, e.Expected, e.Actual)
}

func (e *DocConflictError) Unwrap() error { return ErrDocConflict }

// DocumentStore is one App's view of its own namespace. The atomic boundary is a
// single document replaced whole under CAS: there is no unconditional write, no
// delete, no cross-document transaction, and no secret surface — a document is
// ordinary state, never a vault.
type DocumentStore interface {
	// Read returns the document's revision and payload. A missing document
	// returns RevisionAbsent with a nil payload and no error.
	Read(ctx context.Context, doc DocName) (DocRevision, json.RawMessage, error)

	// Commit replaces the document when its current revision equals expected and
	// returns the new revision. expected == RevisionAbsent creates the document;
	// a mismatch returns *DocConflictError and writes nothing.
	Commit(ctx context.Context, doc DocName, expected DocRevision, payload json.RawMessage) (DocRevision, error)
}
