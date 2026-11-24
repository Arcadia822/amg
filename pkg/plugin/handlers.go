package plugin

import (
	"context"
	"encoding/json"

	"github.com/arcadia/amg/pkg/model"
)

// Handlers is everything one plugin process offers the gateway. Serve runs
// the protocol on stdin/stdout; the gateway drives these handlers from its
// own threads, so every handler must be safe for concurrent use.
type Handlers struct {
	// Apps are the App identities this plugin provides: their schemas, tools,
	// normalization and optional background workers.
	Apps []App
	// Runtimes are the execution targets this plugin offers.
	Runtimes []Runtime
	// Behaviors names the behavior ids this plugin executes. Dispatch must be
	// set when any name is listed.
	Behaviors []string
	// Recognize inspects an incoming webhook. Returning recognized=false
	// falls through to the next plugin and finally the webhook App.
	Recognize RecognizeFunc
	// Dispatch executes one downstream behavior with its real side effect.
	Dispatch DispatchFunc
	// Shutdown runs once when the gateway asks the process to exit.
	Shutdown func()
}

// App is one App identity provided by this plugin. ID must match the id in
// plugin.json; Schema is the mandatory JSON Schema draft 2020-12 event schema
// the gateway compiles into the catalog.
type App struct {
	ID              string
	Name            string
	Icon            string
	Protected       bool
	RetainedHistory bool
	Delivery        model.AppDelivery
	Schema          json.RawMessage
	Templates       []model.RuleTemplate
	TitleTemplate   string
	BodyTemplate    string
	Resources       []model.AppResource
	Credentials     []model.CredentialSpec
	Settings        []model.SettingSpec
	// Capabilities are the end-to-end behaviors this App's provider implements.
	// They travel with the App declaration into the gateway catalog: a capability
	// the process omits here, or fails to declare in its manifest, does not exist
	// for Core.
	Capabilities            []model.AppCapability
	ValidateResourceBinding func(context.Context, string) error
	PreserveLegacyThreads   func(context.Context, string) (any, error)
	// Tools are model-dispatchable tools owned by this App. A tool call
	// arrives with a live ToolCallScope bound to the real caller.
	Tools []Tool

	// Normalize refines one event before admission. It runs inside the
	// gateway's admission pipeline; it receives no capability scope, so it can
	// never publish or subscribe recursively.
	Normalize NormalizeFunc

	// OnEventRead receives committed Agent reads of this App's events.
	OnEventRead func(context.Context, model.Event) error

	// OnActivate starts this App's background workers. The context is
	// canceled when the gateway deactivates or stops the plugin. The
	// AppContext it receives can Publish and use the Store, never Subscribe:
	// there is no caller.
	OnActivate ActivateFunc

	// OnSchedule receives due occurrences for schedules this App registered.
	OnSchedule ScheduleFunc

	// OnManage handles trusted-network management actions for this App.
	OnManage ManageFunc

	// OnSend handles outbound amg_send requests targeting a concrete resource
	// owned by this App. The scope carries the calling session, owner and
	// operation identity, and supports bot-channel reply preflight/recording.
	OnSend SendFunc
}

// Tool is one model-dispatchable tool of an App.
type Tool struct {
	Name        string
	ResourceID  string
	Description string
	// InputSchema is the JSON Schema of the tool arguments, served verbatim
	// in the tool catalog.
	InputSchema map[string]any
	// Handler executes one call. The scope is valid until the handler
	// returns; every use afterwards fails with model.ErrToolCallEnded.
	Handler ToolHandler
}

// Runtime is one execution target this plugin offers. AMG routes session
// creation requests to it; it never runs a harness itself.
type Runtime struct {
	ID          string
	Name        string
	Harnesses   []string
	Description string
	// Status reports the runtime's live state for heartbeat probing.
	Status RuntimeStatusFunc
	// RequestStatus re-queries one previously dispatched creation request.
	RequestStatus RequestStatusFunc
	// CreateSession performs exactly one creation delivery. There is no
	// gateway-local retry: a failure is recorded once against the trigger.
	CreateSession CreateSessionFunc
}

// RuntimeStatus is one heartbeat observation of a Runtime.
type RuntimeStatus struct {
	Online bool
	State  string
	Detail string
}

// ToolHandler executes one App tool call.
type ToolHandler func(ctx context.Context, scope model.ToolCallScope, input json.RawMessage) (any, error)

// NormalizeFunc refines one event before admission.
type NormalizeFunc func(ctx context.Context, event model.Event) (model.Event, error)

// RecognizeFunc inspects an incoming webhook payload.
type RecognizeFunc func(ctx context.Context, headers map[string]string, body json.RawMessage) (bool, model.Event)

// DispatchFunc executes one downstream behavior.
type DispatchFunc func(ctx context.Context, event model.BehaviorEvent) error

// ActivateFunc runs one App's background workers until ctx is canceled.
type ActivateFunc func(ctx context.Context, app model.AppContext)

// ScheduleFunc handles one due schedule fire in the active App background scope.
type ScheduleFunc func(ctx context.Context, app model.AppContext, fire model.ScheduleFire) error

// ManageFunc handles one trusted-network management action for an App.
type ManageFunc func(ctx context.Context, app model.AppContext, action string, input json.RawMessage) (any, error)

// SendFunc handles one outbound amg_send request targeting this App.
type SendFunc func(ctx context.Context, scope model.ToolCallScope, req model.AppSendRequest) (any, error)

// RuntimeStatusFunc reports one Runtime's live state.
type RuntimeStatusFunc func(ctx context.Context) RuntimeStatus

// RequestStatusFunc re-queries one creation request.
type RequestStatusFunc func(ctx context.Context, requestID string) (model.RuntimeCreateResult, error)

// CreateSessionFunc performs one creation delivery.
type CreateSessionFunc func(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
