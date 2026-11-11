package model

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"strings"
)

// Audience modes separate a targeted Event's readable audience from the App's
// ordinary public history. An empty mode keeps the App-wide rules; profile mode
// binds an Event to one immutable owner/Harness/workspace tuple; explicit
// sessions mode binds it to the listed Session IDs only.
const (
	AudienceModeProfile          = "profile"
	AudienceModeExplicitSessions = "explicit_sessions"
	AudienceModeOwner            = "owner"
)

// ProfileAudienceKey is the stable digest of one profile tuple. Core stores the
// digest, never the tuple, in an Event and compares it against a caller's
// resolved profile before any dispatch, notification, listing or detail read.
func ProfileAudienceKey(ownerID, harness, workspace string) string {
	tuple, _ := json.Marshal([]string{
		strings.TrimSpace(ownerID),
		strings.TrimSpace(harness),
		CanonicalWorkspace(workspace),
	})
	sum := sha256.Sum256(tuple)
	return hex.EncodeToString(sum[:])
}

// CanonicalWorkspace normalizes a workspace path for identity comparison. It
// never resolves symlinks or reads the filesystem: the same declared path must
// compare equal across processes and hosts.
func CanonicalWorkspace(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return ""
	}
	return filepath.Clean(path)
}

// SessionProfile is the immutable identity a registered Session resolves for
// profile-bound resources.
type SessionProfile struct {
	OwnerID   string `json:"owner_id"`
	Harness   string `json:"harness"`
	Workspace string `json:"workspace"`
	Key       string `json:"key"`
}

// NewSessionProfile builds one profile and its digest.
func NewSessionProfile(ownerID, harness, workspace string) SessionProfile {
	profile := SessionProfile{
		OwnerID:   strings.TrimSpace(ownerID),
		Harness:   strings.TrimSpace(harness),
		Workspace: CanonicalWorkspace(workspace),
	}
	profile.Key = ProfileAudienceKey(profile.OwnerID, profile.Harness, profile.Workspace)
	return profile
}

// Complete reports whether the profile carries every identity part. An
// incomplete profile never binds a named Inbox.
func (p SessionProfile) Complete() bool {
	return p.OwnerID != "" && p.Harness != "" && p.Workspace != ""
}

// Matches reports whether the profile is exactly the Event's profile audience.
func (p SessionProfile) Matches(key string) bool {
	return key != "" && p.Key == key
}

// ReceiverRoute is the Core-issued dispatch fact a Task stores for its one
// receiver. Revision is the subscription's monotonic revision and
// ProfileGeneration the digest of the resolved execution snapshot. A session
// route names the target Session it delivers into; an agent route leaves that
// empty and launches through its new-session rule. Core revalidates every field
// under the admission transaction and never falls back.
type ReceiverRoute struct {
	SubscriptionID    string `json:"subscription_id"`
	Revision          uint64 `json:"revision"`
	ProfileGeneration string `json:"profile_generation"`
	TargetSessionID   string `json:"target_session_id,omitempty"`
}

// Targeted publication kinds. They are internal to the Task App and Core and
// never become a model-facing address.
const (
	TargetedKindTaskAssigned  = "task.assigned"
	TargetedKindTaskLifecycle = "task.lifecycle"
	TargetedKindTaskMessage   = "task.message"
	TargetedKindTaskControl   = "task.control"
	// TargetedKindInboxProfile is the durable admission kind of one profile-bound
	// Inbox Event. It is not a Task route: recovery matches it through the ordinary
	// profile-gated pipeline, while Task kinds stay on the exact targeted branch.
	TargetedKindInboxProfile = "inbox_profile"
)

// Targeted admission states.
const (
	TargetedAdmissionPrepared  = "prepared"
	TargetedAdmissionCommitted = "committed"
	TargetedAdmissionRejected  = "rejected"
	TargetedAdmissionUnknown   = "unknown"
)

// Live delivery states for one targeted admission.
const (
	TargetedLiveNotAttempted = "not_attempted"
	TargetedLiveAttempted    = "attempted"
	TargetedLiveEnqueued     = "enqueued"
	TargetedLiveUnknown      = "unknown"
)

// Targeted publish outcomes returned to the App. confirmed means the Event was
// admitted; rejected means Core proved no Event was appended; unknown means the
// Event may exist and its live outcome is not durably known.
const (
	TargetedResultConfirmed = "confirmed"
	TargetedResultRejected  = "rejected"
	TargetedResultUnknown   = "unknown"
)

// TargetedPublishRequest is one Task-App-scoped publication. Core fills nothing
// from a model argument: the App supplies the exact Event, the pinned receiver
// fact, the receipt subscription and (for a direct message) the explicit
// audience. A Task App can address no other receiver.
type TargetedPublishRequest struct {
	OperationID string
	Kind        string
	TaskID      string
	EffectID    string
	Event       Event
	// Receiver is required for task.assigned and nil otherwise.
	Receiver *ReceiverRoute
	// ReceiptSubscriptionID receives a lifecycle event; assigned events may also
	// name the parent receipt so the initiating Session observes the task state.
	ReceiptSubscriptionID string
	// Audience is required for task.message: the exact participating Sessions.
	Audience []string
	// GrantID is the exact active participant grant a task.message uses.
	GrantID string
	// CallerSessionID is the real sender the Task App derived from its scope.
	CallerSessionID string
	// RecipientSessionID is the one live endpoint a task.message frame targets.
	RecipientSessionID string
	// Message is the full frame carried to the recipient's Harness.
	Message *TaskMessageFrame
}

// TargetedPublishResult is the durable outcome of one targeted publication.
type TargetedPublishResult struct {
	Status       string `json:"status"`
	EventID      string `json:"event_id,omitempty"`
	LiveDelivery string `json:"live_delivery,omitempty"`
	Reason       string `json:"reason,omitempty"`
}

// TaskParticipantGrantRequest binds one Task's exact parent receipt Session and
// accepted child Session.
type TaskParticipantGrantRequest struct {
	TaskID          string
	ParentSessionID string
	ChildSessionID  string
}

// TaskMessageRequest is one participant-checked direct message. The sender and
// recipient never come from a tool argument: the Task App resolves them from
// the Task record and the active grant.
type TaskMessageRequest struct {
	GrantID            string
	TaskID             string
	CallerSessionID    string
	RecipientSessionID string
	ParentSessionID    string
	ChildSessionID     string
	Content            string
	Data               json.RawMessage
	// EventID is the stable identity the Task App minted for this message. Core
	// uses it as the Event and JetStream deduplication key.
	EventID string
}

// TaskControlFrame is one ephemeral cooperative-cancellation frame. Core never
// stores or replays it.
type TaskControlFrame struct {
	TaskID    string
	SessionID string
	Kind      string
}

// TaskAppContext is the Task-App-scoped surface Core exposes in addition to the
// ordinary AppContext. It accepts only Core-issued receiver facts and grants,
// so an ordinary App publication can never widen a targeted route.
type TaskAppContext interface {
	PublishToReceivers(context.Context, TargetedPublishRequest) (TargetedPublishResult, error)
	IssueTaskParticipantGrant(context.Context, TaskParticipantGrantRequest) (string, error)
	CloseTaskParticipantGrant(context.Context, string) error
	SendTaskMessage(context.Context, TaskMessageRequest) (TargetedPublishResult, error)
	SendTaskControl(context.Context, TaskControlFrame) error
	// AuthorizeTargetedAssignment lets the Task App authorize dispatch of one
	// already-recorded assignment after revalidating its effect under the gate.
	AuthorizeTargetedAssignment(context.Context, string) (TargetedPublishResult, error)
	// RejectTargetedAssignment invalidates an unappended assignment admission.
	RejectTargetedAssignment(context.Context, string, string) error
	// GrantTaskEventAudience stamps the retained history of one legacy task with
	// its proven participants' private audience. Events whose participants cannot
	// be proven are left private.
	GrantTaskEventAudience(context.Context, TaskHistoryAudienceRequest) error
	// DeliveryReceivers reports every execution receiver Core recorded for one
	// admitted Task Event, excluding the exact parent receipt subscription. A
	// launch that never resolved to a Session is still a receiver, so the
	// TaskStore migration never classifies an unresolved extra dispatch as single.
	DeliveryReceivers(context.Context, string, string) ([]DeliveryLaunch, error)
}

// EventAudience is the private audience Core derives for one inbound Event from
// the App's own binding state. It is never taken from a sender argument.
type EventAudience struct {
	Mode    string `json:"mode"`
	Key     string `json:"key,omitempty"`
	InboxID string `json:"inbox_id,omitempty"`
}

// TaskHistoryAudienceRequest grants the retained Task history of one task its
// exact private audience. The Task App resolves the participants from its own
// store and from Core's delivery facts; Core stamps only the Events it already
// holds, and an unproven participant leaves the history private.
type TaskHistoryAudienceRequest struct {
	TaskID          string
	ParentSessionID string
	ChildSessionID  string
}

// EventAudienceResolver is an optional catalog capability. The built-in Inbox
// App implements it: a named Inbox Event receives its bound profile audience
// before admission, and a publication to a legacy_unbound Inbox is refused.
type EventAudienceResolver interface {
	ResolveEventAudience(ctx context.Context, appID, channel string) (EventAudience, bool, error)
}
