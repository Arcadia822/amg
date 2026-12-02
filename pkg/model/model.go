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
	ResourceID  string `json:"resource_id,omitempty"`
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
	Harness      string   `json:"harness,omitempty"`
	Workspace    string   `json:"workspace,omitempty"`
	Registered   bool     `json:"registered,omitempty"`
	RuleChannels []string `json:"rule_channels,omitempty"`
	// LegacyReadChannels are the pre-cutover default Inbox addresses this caller
	// may still read from retained history. They create no subscription, badge,
	// notification or publish right.
	LegacyReadChannels []string `json:"legacy_read_channels,omitempty"`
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
	Mode       string `json:"mode,omitempty"`
	ResourceID string `json:"resource_id,omitempty"`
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
	ResourceIDs       []string          `json:"resource_ids,omitempty"`
	AudienceOwner     string            `json:"-"`
	// BindInboxID/BindProfile carry one idempotent profile-binding request from
	// the Inbox authorizer to Core. The Inbox file records the binding first; Core
	// stamps the retained Events and suppresses incompatible reader state under
	// the same request authorization, so a publish and a bind are wholly ordered.
	BindInboxID string         `json:"bind_inbox_id,omitempty"`
	BindProfile SessionProfile `json:"-"`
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
	App        string `json:"-"`
	ResourceID string `json:"resource_id,omitempty"`
}

type AppToolCatalog interface {
	AppTools() []AppToolDefinition
	CallAppTool(ctx context.Context, call AppToolCall, args json.RawMessage) (any, error)
}

type AppResourceManager interface {
	ManageResource(ctx context.Context, app, resourceID, action string) (any, error)
}

type AppResourceBindingValidator interface {
	ValidateResourceBinding(context.Context, string, string) error
}

type AppMessageComposer interface {
	ComposeMessage(ctx context.Context, app, sender string, req SendRequest) (Event, error)
}

// AppTargetResolver resolves a SendRequest target address to an App ID.
type AppTargetResolver interface {
	ResolveTargetApp(target string) string
}

// AppTargetResourceResolver resolves a SendRequest target address to both its
// destination App ID and its concrete Resource ID (when the target names one).
type AppTargetResourceResolver interface {
	ResolveTarget(target string) (appID, resourceID string)
}

// AppSendRequest is the gateway-resolved outbound send request delivered to an
// App's outbound message handler. AppID, ResourceID, SenderSessionID and
// SenderOwnerID come from Core's authoritative resolution, never from tool args.
type AppSendRequest struct {
	AppID           string      `json:"app_id"`
	ResourceID      string      `json:"resource_id,omitempty"`
	SenderSessionID string      `json:"sender_session_id"`
	SenderOwnerID   string      `json:"sender_owner_id,omitempty"`
	Request         SendRequest `json:"request"`
}

// SendOutcome is the unified result of an amg_send invocation: either an
// admitted internal Event (such as an Inbox message) or an App-delivered
// outbound receipt (such as a Feishu message receipt).
type SendOutcome struct {
	Event   *Event `json:"event,omitempty"`
	Receipt any    `json:"receipt,omitempty"`
}

// AppOutboundSender delivers a SendRequest through an App's own outbound
// message handler (for example a channel plugin) with a live ToolCallScope
// bound to the calling session and resolved concrete resource.
type AppOutboundSender interface {
	SupportsOutboundSend(app string) bool
	SendAppMessage(ctx context.Context, scope ToolCallScope, req AppSendRequest) (any, error)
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
	ID          string           `json:"id"`
	Name        string           `json:"name"`
	Channel     string           `json:"channel"`
	OwnerID     string           `json:"owner_id,omitempty"`
	Delivery    ResourceDelivery `json:"delivery"`
	Status      string           `json:"status"`
	CreatedAt   time.Time        `json:"created_at"`
	BindingMode string           `json:"binding_mode,omitempty"`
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
	// Truncated reports that Title/Body omit part of the event's content (cut at
	// the summary limits, or a placeholder for non-text content), so a reader
	// needs the full event to see it. Omitted when the summary is complete.
	Truncated bool `json:"truncated,omitempty"`
}

type Source struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers,omitempty"`
}

type Event struct {
	ID         string `json:"id"`
	AppID      string `json:"app_id"`
	Type       string `json:"type"`
	ResourceID string `json:"resource_id,omitempty"`
	Channel    string `json:"channel,omitempty"`
	DedupKey   string `json:"dedup_key,omitempty"`
	MergeKey   string `json:"merge_key,omitempty"`
	// CorrelationID links a reply or receipt back to the request it answers; it is
	// filled by the tools that own that relationship (Task), never by a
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
	// AudienceMode/AudienceKey bind a profile-scoped Event to one immutable
	// owner/Harness/workspace digest. They travel with the Event so recovery
	// re-indexes and re-dispatches it with the same audience instead of falling
	// back to App-wide matching. Detail reads never expose them.
	AudienceMode string `json:"audience_mode,omitempty"`
	AudienceKey  string `json:"audience_key,omitempty"`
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
// end is committed. Endpoint facts record whether the plugin process currently
// holds the session's notification stream: they are an observation of that
// stream, never an inference from traffic, and neither is a lifecycle end. A
// reconnect, a dropped connection, an idle session and a hub restart are none of
// these: no code guesses an end.
const (
	SessionEventRegistered      = "registered"
	SessionEventEnded           = "ended"
	SessionEventEndpointOnline  = "endpoint_online"
	SessionEventEndpointOffline = "endpoint_offline"
)

// SessionFact is the persisted lifecycle fact of one session: its stable
// identity, the trigger that launched it when one did, its explicit end when one
// has been recorded, and whether the session's notification endpoint is
// attached right now. EndpointOnline means the plugin process holds the stream;
// it is never inferred from traffic, and an absent endpoint is a disconnect, not
// an end. EndpointSeenAt is the last time that stream detached. It carries no
// credential, transport or storage detail. Core is the only writer; an App
// observes the fact and never keeps its own copy as the source of truth.
type SessionFact struct {
	SessionID      string     `json:"session_id"`
	TriggerID      string     `json:"trigger_id,omitempty"`
	OwnerID        string     `json:"owner_id,omitempty"`
	Title          string     `json:"title,omitempty"`
	Harness        string     `json:"harness,omitempty"`
	Workspace      string     `json:"workspace,omitempty"`
	Status         string     `json:"status"`
	RegisteredAt   time.Time  `json:"registered_at"`
	EndedAt        *time.Time `json:"ended_at,omitempty"`
	EndpointOnline bool       `json:"endpoint_online"`
	EndpointSeenAt *time.Time `json:"endpoint_seen_at,omitempty"`
	// EndpointLeaseExpiresAt is when the live endpoint must next acknowledge its
	// one-use challenge. An online endpoint whose lease has expired is no longer
	// a usable delivery path, so a reader must judge both facts together.
	EndpointLeaseExpiresAt *time.Time `json:"endpoint_lease_expires_at,omitempty"`
	// LastHeartbeatAt is the most recent plugin/endpoint heartbeat observed for
	// this session, used to determine liveness for agent name takeover.
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
}

// SubscriptionSummary is a compact summary of a subscription migrated during
// session agent takeover.
type SubscriptionSummary struct {
	ID         string      `json:"id"`
	AppID      string      `json:"app_id"`
	ResourceID string      `json:"resource_id,omitempty"`
	Channel    string      `json:"channel,omitempty"`
	Mode       string      `json:"mode"`
	Filters    []Condition `json:"filters,omitempty"`
	Behaviors  []string    `json:"behaviors,omitempty"`
}

// SessionAgentAttachment is the result of claiming or taking over a stable
// agent name on a live session via PUT /api/v1/sessions/{id}/agent or
// amg_agent_claim.
type SessionAgentAttachment struct {
	ID                     string                `json:"id"`
	OwnerID                string                `json:"owner_id"`
	Name                   string                `json:"name"`
	TakenOverSessions      []string              `json:"taken_over_sessions,omitempty"`
	CancelledSubscriptions int                   `json:"cancelled_subscriptions,omitempty"`
	MigratedSubscriptions  []SubscriptionSummary `json:"migrated_subscriptions,omitempty"`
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

// Condition operator value shapes. They let the Core matcher, the plugin
// validator and matcher, and the published amg_subscribe input schema derive
// one operator set instead of each keeping a copy that can drift.
type ConditionOpValue int

const (
	// ConditionValueField is eq/in: the value is validated against the field's
	// own declared schema, and in wraps the field value in an array.
	ConditionValueField ConditionOpValue = iota
	// ConditionValueBool is exists: the value is the presence predicate.
	ConditionValueBool
	// ConditionValueNumber is gte/lte: the value is the numeric bound.
	ConditionValueNumber
	// ConditionValueString is prefix: the value is the string prefix.
	ConditionValueString
)

// conditionOperatorOrder is the canonical operator order; error text, published
// enums and tests read the allowlist in this order.
var conditionOperatorOrder = []string{"eq", "in", "exists", "gte", "lte", "prefix"}

// ConditionOperators is the single operator allowlist shared by every runtime
// path. An operator outside it is rejected at subscription time instead of being
// accepted and matching nothing.
var ConditionOperators = map[string]ConditionOpValue{
	"eq":     ConditionValueField,
	"in":     ConditionValueField,
	"exists": ConditionValueBool,
	"gte":    ConditionValueNumber,
	"lte":    ConditionValueNumber,
	"prefix": ConditionValueString,
}

// SupportedConditionOp reports one operator's registry entry.
func SupportedConditionOp(op string) (ConditionOpValue, bool) {
	value, ok := ConditionOperators[op]
	return value, ok
}

// ConditionOperatorNames lists every supported operator in canonical order.
func ConditionOperatorNames() []string {
	return append([]string(nil), conditionOperatorOrder...)
}

// ConditionOperatorList renders the supported operators for error text.
func ConditionOperatorList() string {
	return strings.Join(conditionOperatorOrder, ", ")
}

// CompareJSONNumbers orders two JSON number literals exactly, without any
// float64 conversion and without materializing the value: each literal is
// normalized to its sign, significant decimal digits and power-of-ten exponent,
// and the order follows from those fields. Integers beyond 2^53, long fractions
// and exponents too large for a fixed-size rational (1e1000001) therefore
// compare mathematically instead of failing or rounding. It reports false when
// either literal is not a JSON number. Both the Core matcher and the plugin
// matcher use it, so an ordered condition never loses precision on either
// delivery path.
func CompareJSONNumbers(a, b json.Number) (int, bool) {
	left, leftOK := parseJSONDecimal(a.String())
	right, rightOK := parseJSONDecimal(b.String())
	if !leftOK || !rightOK {
		return 0, false
	}
	return left.cmp(right), true
}

// decimal is one JSON number literal as sign * digits * 10^exp. digits carries
// neither leading nor trailing zeros; zero is sign 1 with empty digits. The
// exponent is an arbitrary-precision signed decimal integer because JSON allows
// any number of exponent digits: keeping it digit-wise means no bignum is
// allocated for the value and no exponent is clamped, rounded or special-cased.
type decimal struct {
	sign   int
	digits string
	exp    signedDecimal
}

// cmp orders two parsed decimals exactly.
func (d decimal) cmp(other decimal) int {
	switch {
	case d.digits == "" && other.digits == "":
		return 0
	case d.digits == "":
		if other.sign < 0 {
			return 1
		}
		return -1
	case other.digits == "":
		if d.sign < 0 {
			return -1
		}
		return 1
	}
	if d.sign != other.sign {
		return d.sign
	}
	// The decimal order (exponent plus significant digit count) decides the
	// magnitude first; digits only matter when two orders are equal.
	magnitude := d.exp.addInt64(int64(len(d.digits))).
		cmp(other.exp.addInt64(int64(len(other.digits))))
	if magnitude == 0 {
		magnitude = compareMantissaDigits(d.digits, other.digits)
	}
	if d.sign < 0 {
		return -magnitude
	}
	return magnitude
}

// parseJSONDecimal parses one JSON number literal (RFC 8259) into its exact
// sign, digits and exponent. Anything else reports false, so a malformed literal
// is never ordered.
func parseJSONDecimal(literal string) (decimal, bool) {
	var parsed decimal
	rest := literal
	negative := false
	if rest != "" && rest[0] == '-' {
		negative = true
		rest = rest[1:]
	}
	integerEnd := 0
	for integerEnd < len(rest) && isASCIIDigit(rest[integerEnd]) {
		integerEnd++
	}
	if integerEnd == 0 || (integerEnd > 1 && rest[0] == '0') {
		// No integer part, or a leading zero JSON forbids.
		return parsed, false
	}
	digits := rest[:integerEnd]
	rest = rest[integerEnd:]
	fractionDigits := 0
	if len(rest) > 0 && rest[0] == '.' {
		rest = rest[1:]
		fractionEnd := 0
		for fractionEnd < len(rest) && isASCIIDigit(rest[fractionEnd]) {
			fractionEnd++
		}
		if fractionEnd == 0 {
			return parsed, false
		}
		digits += rest[:fractionEnd]
		fractionDigits = fractionEnd
		rest = rest[fractionEnd:]
	}
	var exponent signedDecimal
	if len(rest) > 0 {
		if rest[0] != 'e' && rest[0] != 'E' {
			return parsed, false
		}
		rest = rest[1:]
		exponentNegative := false
		if len(rest) > 0 && (rest[0] == '+' || rest[0] == '-') {
			exponentNegative = rest[0] == '-'
			rest = rest[1:]
		}
		if rest == "" {
			return parsed, false // an exponent marker requires at least one digit
		}
		for i := 0; i < len(rest); i++ {
			if !isASCIIDigit(rest[i]) {
				return parsed, false
			}
		}
		start := 0
		for start < len(rest) && rest[start] == '0' {
			start++
		}
		exponent = signedDecimal{neg: exponentNegative && start < len(rest), digits: rest[start:]}
	}
	// value = (integer digits + fraction digits) * 10^(-fraction length), so
	// every trailing zero of the mantissa moves into the exponent.
	lead := 0
	for lead < len(digits) && digits[lead] == '0' {
		lead++
	}
	digits = digits[lead:]
	trailing := 0
	for trailing < len(digits) && digits[len(digits)-1-trailing] == '0' {
		trailing++
	}
	digits = digits[:len(digits)-trailing]
	if digits == "" {
		return decimal{sign: 1}, true
	}
	parsed.sign = 1
	if negative {
		parsed.sign = -1
	}
	parsed.digits = digits
	parsed.exp = exponent.addInt64(int64(trailing) - int64(fractionDigits))
	return parsed, true
}

// compareMantissaDigits compares two normalized digit strings whose decimal
// orders are equal. Both start at the same position, so comparing digit by digit
// (the shorter side reading as trailing zeros) is the numeric comparison.
func compareMantissaDigits(a, b string) int {
	size := max(len(a), len(b))
	for i := range size {
		left, right := byte('0'), byte('0')
		if i < len(a) {
			left = a[i]
		}
		if i < len(b) {
			right = b[i]
		}
		switch {
		case left < right:
			return -1
		case left > right:
			return 1
		}
	}
	return 0
}

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }

// signedDecimal is a signed base-10 integer held as its digits without leading
// zeros; empty digits are zero and never negative. It exists so a JSON number's
// exponent stays exact however many digits it carries.
type signedDecimal struct {
	neg    bool
	digits string
}

// cmp orders two signed decimals exactly.
func (d signedDecimal) cmp(other signedDecimal) int {
	switch {
	case d.digits == "" && other.digits == "":
		return 0
	case d.digits == "":
		if other.neg {
			return 1
		}
		return -1
	case other.digits == "":
		if d.neg {
			return -1
		}
		return 1
	case d.neg != other.neg:
		if d.neg {
			return -1
		}
		return 1
	}
	magnitude := compareDecimalDigits(d.digits, other.digits)
	if d.neg {
		return -magnitude
	}
	return magnitude
}

// addInt64 adds a small integer exactly, whatever the receiver's magnitude.
func (d signedDecimal) addInt64(delta int64) signedDecimal {
	if delta == 0 {
		return d
	}
	negative := delta < 0
	magnitude := uint64(delta)
	if negative {
		magnitude = uint64(-(delta + 1)) + 1
	}
	return addSignedDecimals(d, signedDecimal{neg: negative, digits: strconv.FormatUint(magnitude, 10)})
}

func addSignedDecimals(a, b signedDecimal) signedDecimal {
	switch {
	case a.digits == "":
		return b
	case b.digits == "":
		return a
	case a.neg == b.neg:
		return signedDecimal{neg: a.neg, digits: addDecimalDigits(a.digits, b.digits)}
	}
	switch order := compareDecimalDigits(a.digits, b.digits); {
	case order == 0:
		return signedDecimal{}
	case order > 0:
		return signedDecimal{neg: a.neg, digits: subtractDecimalDigits(a.digits, b.digits)}
	default:
		return signedDecimal{neg: b.neg, digits: subtractDecimalDigits(b.digits, a.digits)}
	}
}

// compareDecimalDigits compares two non-negative decimals without leading zeros.
func compareDecimalDigits(a, b string) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	return strings.Compare(a, b)
}

// addDecimalDigits adds two non-negative decimals without leading zeros.
func addDecimalDigits(a, b string) string {
	size := max(len(a), len(b))
	out := make([]byte, size+1)
	carry := 0
	for i := range size {
		sum := carry
		if i < len(a) {
			sum += int(a[len(a)-1-i] - '0')
		}
		if i < len(b) {
			sum += int(b[len(b)-1-i] - '0')
		}
		out[size-i] = byte('0' + sum%10)
		carry = sum / 10
	}
	if carry > 0 {
		out[0] = byte('0' + carry)
		return string(out)
	}
	return string(out[1:])
}

// subtractDecimalDigits subtracts b from a, where a >= b and neither has leading
// zeros. It returns "" for a zero difference.
func subtractDecimalDigits(a, b string) string {
	out := make([]byte, len(a))
	borrow := 0
	for i := range len(a) {
		difference := int(a[len(a)-1-i]-'0') - borrow
		borrow = 0
		if i < len(b) {
			difference -= int(b[len(b)-1-i] - '0')
		}
		if difference < 0 {
			difference += 10
			borrow = 1
		}
		out[len(a)-1-i] = byte('0' + difference)
	}
	start := 0
	for start < len(out)-1 && out[start] == '0' {
		start++
	}
	if start == len(out)-1 && out[start] == '0' {
		return ""
	}
	return string(out[start:])
}

// Subscription modes. An in-session subscription belongs to the session that
// created it and ends with that session; a new-session subscription belongs to a
// stable Agent identity, outlives its creator, and launches one fresh Harness
// session per new matching event.
const (
	SubscriptionModeInSession  = "in-session"
	SubscriptionModeNewSession = "new-session"
)

// Subscription lifecycle states. A subscription starts active and ends in exactly
// one terminal state: consumed when a once subscription selects its first event,
// expired when its deadline passes, or cancelled when it is unsubscribed. The
// terminal state is a recorded fact: a later configuration write never revives it,
// and only a new subscription id starts a new active record.
const (
	SubscriptionStatusActive    = "active"
	SubscriptionStatusConsumed  = "consumed"
	SubscriptionStatusExpired   = "expired"
	SubscriptionStatusCancelled = "cancelled"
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
	ResourceID      string           `json:"resource_id,omitempty"`
	SessionScoped   bool             `json:"session_scoped,omitempty"`
	Filters         []Condition      `json:"filters"`
	EnableNotify    bool             `json:"enable-notify"`
	ExplicitNotify  *bool            `json:"-"`
	NewSessionSetup *NewSessionSetup `json:"new-session-setup,omitempty"`
	// CleanupRef is minted only when an App tool call created the subscription
	// on its caller's behalf, and it stays bound to that App, caller, step and
	// this id. It is a transient handle for background cleanup, never a stored
	// row field and never authority over another owner's subscriptions.
	CleanupRef   CleanupRef    `json:"-"`
	Once         bool          `json:"once"`
	Deadline     string        `json:"deadline,omitempty"`
	LaunchBudget *LaunchBudget `json:"launch-budget,omitempty"`
	Enabled      bool          `json:"enabled"`
	Behaviors    []string      `json:"behaviors,omitempty"`
	CreatedAt    time.Time     `json:"created_at"`
	// Status and the terminal facts are server-owned lifecycle state. Status is
	// one of the SubscriptionStatus values; ExpiredAt is the deadline that ended
	// an expired record, TerminatedAt when the terminal transition was recorded,
	// and TerminalEventID the event a consumed record selected.
	Status          string                `json:"status"`
	ExpiredAt       string                `json:"expired_at,omitempty"`
	TerminatedAt    string                `json:"terminated_at,omitempty"`
	TerminalEventID string                `json:"terminal_event_id,omitempty"`
	DeliveryPolicy  *DeliveryPolicy       `json:"delivery-policy,omitempty"`
	Delivery        *DeliveryBatchSummary `json:"delivery,omitempty"`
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
	ResourceID      string           `json:"resource_id,omitempty"`
	SessionScoped   bool             `json:"session_scoped,omitempty"`
	Filters         []Condition      `json:"filters"`
	EnableNotify    *bool            `json:"enable-notify"`
	Once            bool             `json:"once,omitempty"`
	Deadline        string           `json:"deadline,omitempty"`
	NewSessionSetup *NewSessionSetup `json:"new-session-setup"`
	LaunchBudget    *LaunchBudget    `json:"launch-budget,omitempty"`
	Enabled         *bool            `json:"enabled"`
	Behaviors       []string         `json:"behaviors"`
	CreatedAt       time.Time        `json:"created_at"`
	DeliveryPolicy  *DeliveryPolicy  `json:"delivery-policy,omitempty"`
}

// UnmarshalJSON keeps the management and configuration entries as strict as the
// tool surface: an explicit null once, deadline, launch-budget or delivery-policy
// is a stated invalid value, not an omitted one - a decoded default cannot tell
// the two apart - an empty deadline never silently becomes an omitted one, and
// unknown fields stay refused exactly as the decoding entries always refused
// them. The standard decoder matches field names case-insensitively, so every
// spelling of a stated key is checked here; otherwise a case variant could slip a
// null past the boundary.
func (r *SubscriptionRequest) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for key, raw := range fields {
		switch {
		case strings.EqualFold(key, "once"):
			if string(raw) == "null" {
				return errors.New("once must be a boolean, got null")
			}
		case strings.EqualFold(key, "deadline"):
			if string(raw) == "null" {
				return errors.New("deadline must be an RFC3339 timestamp, got null")
			}
			var literal string
			if err := json.Unmarshal(raw, &literal); err == nil && strings.TrimSpace(literal) == "" {
				return errors.New("deadline must be an RFC3339 timestamp; omit the field to state no deadline")
			}
		case strings.EqualFold(key, "launch-budget"):
			// A case variant may never widen a stated budget into the default.
			if string(raw) == "null" {
				return errors.New("launch-budget must be a JSON object, got null")
			}
		case strings.EqualFold(key, "delivery-policy"):
			if string(raw) == "null" {
				return errors.New("delivery-policy must be a JSON object, got null")
			}
		}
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
		ResourceID:         r.ResourceID,
		SessionScoped:      r.SessionScoped,
		Filters:            r.Filters,
		EnableNotify:       notify,
		Once:               r.Once,
		Deadline:           r.Deadline,
		ExplicitNotify:     r.EnableNotify,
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
	Format         string          `json:"format"`
	Target         string          `json:"target"`
	Title          string          `json:"title,omitempty"`
	Content        string          `json:"content"`
	Data           json.RawMessage `json:"data,omitempty"`
	Mode           string          `json:"mode,omitempty"`
	MessageID      string          `json:"message_id,omitempty"`
	ReplyToEventID string          `json:"reply_to_event_id,omitempty"`
	ReplyInThread  bool            `json:"reply_in_thread,omitempty"`
	RenderMode     string          `json:"render_mode,omitempty"`
	Card           json.RawMessage `json:"card,omitempty"`
	CardSpec       json.RawMessage `json:"card_spec,omitempty"`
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

// HistoricalAppID is the read-only archive identity the FAC-23 cutover
// rewrites the stored events of the removed builtin messaging Apps
// (agent_message, webhook) into. It has no catalog entry and accepts no
// publication, subscription or normalization: it exists so the past stays
// readable through the ordinary read paths without reviving a living App API.
const HistoricalAppID = "historical"

// HistoricalEnvelopeFormat identifies the data envelope a migrated event
// carries. Original carries the source identity facts (app_id, type, channel)
// and Payload the source payload verbatim, so the migration is a lossless
// identity rewrite rather than a reinterpretation of the past.
const (
	HistoricalEnvelopeFormat = "amg.historical.v1"
	HistoricalOriginalKey    = "original"
	HistoricalPayloadKey     = "payload"
)

type App struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	Icon            string          `json:"icon,omitempty"`
	PluginID        string          `json:"plugin_id"`
	Enabled         bool            `json:"enabled"`
	Protected       bool            `json:"protected,omitempty"`
	RetainedHistory bool            `json:"retained_history,omitempty"`
	ReadReceipts    bool            `json:"read_receipts,omitempty"`
	ScheduleHandler bool            `json:"schedule_handler,omitempty"`
	MessageSender   bool            `json:"message_sender,omitempty"`
	Delivery        AppDelivery     `json:"delivery"`
	Schema          json.RawMessage `json:"schema"`
	EventTypes      []string        `json:"event_types"`
	Fields          []Field         `json:"fields"`
	Templates       []RuleTemplate  `json:"templates"`
	TitleTemplate   string          `json:"title_template,omitempty"`
	BodyTemplate    string          `json:"body_template,omitempty"`
	Resources       []AppResource   `json:"resources,omitempty"`
	// Capabilities are the behaviors this App's provider implements end to end.
	// A declaration is a provider fact only: it never means a resource is bound,
	// a subscription exists, a runtime is selected or a session has been
	// verified. Core keeps those levels separate in BotChannel.
	Capabilities []AppCapability `json:"capabilities,omitempty"`
	// Credentials and Settings are the values this App needs from the vault. They are
	// declared per App, never per plugin, so a value belongs to exactly one App and is
	// only ever injected into a process for the plugin that declares that App. A
	// credential's value never appears in the manifest: the declaration only names it,
	// names the environment variable it is injected as, and says whether the plugin
	// refuses to start without it. A setting carries a non-secret default; a value that
	// must stay secret is declared as a credential instead of a default here.
	Credentials []CredentialSpec `json:"credentials,omitempty"`
	Settings    []SettingSpec    `json:"settings,omitempty"`
}

// AppCapability names one end-to-end behavior an App's provider implements.
// BotChannelCapability is the only name Core validates today: an App that
// declares it can let one persistent identity take part in one or more of the
// conversation shapes below, be woken by an ordinary incoming message, and
// answer in the same conversation with the same bot account.
type AppCapability struct {
	Name string `json:"name"`
	// Modes are the conversation shapes the provider implements for this
	// capability. The declaration is a provider fact: it never means a concrete
	// resource is bound or that an exchange was verified. Only
	// BotChannelModeCore carries a reply contract Core can prove, so only a
	// declaration containing core requires ConversationField, DirectField and
	// DirectValues.
	Modes []string `json:"modes"`
	// InboundEventTypes are the event types that carry a human's incoming
	// message for this capability. A verification receipt must answer one of
	// them, so a notification-only or thread-only event cannot pass as a
	// two-way exchange.
	InboundEventTypes []string `json:"inbound_event_types,omitempty"`
	// ConversationField is the dotted data path naming the platform
	// conversation an inbound event belongs to (for example "data.chat_id").
	// Core compares that value with a reply receipt; it never parses provider
	// payloads of its own.
	ConversationField string `json:"conversation_field,omitempty"`
	// DirectField and DirectValues declare how an inbound event proves it came
	// from a one-to-one direct conversation. A bot channel answers a human, not
	// a group, so Core resolves DirectField out of the event payload and
	// requires its value to be one of DirectValues before it authorizes a send.
	// Core holds no provider vocabulary: the values are the App's own.
	DirectField  string   `json:"direct_field,omitempty"`
	DirectValues []string `json:"direct_values,omitempty"`
	// IdempotencyWindowSeconds is how long the provider guarantees that a
	// repeated send with the same idempotency key cannot create a second
	// message. Core only authorizes a resend of an ambiguous attempt inside
	// this window; zero means no guarantee, so an ambiguous outcome is never
	// resent automatically.
	IdempotencyWindowSeconds int `json:"idempotency_window_seconds,omitempty"`
}

// BotChannelCapability is the capability name for a two-way bot channel.
const BotChannelCapability = "bot_channel"

// The conversation shapes a bot_channel provider can declare. Every declared
// shape is reported by Core, but only BotChannelModeCore carries the reply
// contract Core proves end to end - conversation resolution, direct-conversation
// proof, an exclusive claim and a recorded exchange. The other shapes are
// provider facts for discovery: thread, group and group-thread routing is the
// App's own composition over channels, resources and subscriptions.
const (
	// BotChannelModeCore is a one-to-one conversation between the bound owner
	// and the bot.
	BotChannelModeCore = "core"
	// BotChannelModeThread is a conversation carried by a platform thread or a
	// work item such as an issue or pull request.
	BotChannelModeThread = "thread"
	// BotChannelModeGroup is a group conversation.
	BotChannelModeGroup = "group"
	// BotChannelModeGroupThread is a topic thread inside a group conversation
	// (the Slack, Discord and Lark "group + thread" shape).
	BotChannelModeGroupThread = "group_thread"
)

// BotChannelModes lists every conversation shape Core validates, in a stable
// order. Callers that gate behavior on a declaration read this list instead of
// repeating the vocabulary.
func BotChannelModes() []string {
	return []string{
		BotChannelModeCore,
		BotChannelModeThread,
		BotChannelModeGroup,
		BotChannelModeGroupThread,
	}
}

// IsBotChannelMode reports whether mode is one of the shapes Core validates.
func IsBotChannelMode(mode string) bool {
	switch mode {
	case BotChannelModeCore, BotChannelModeThread, BotChannelModeGroup, BotChannelModeGroupThread:
		return true
	default:
		return false
	}
}

// BotChannelReply is one provider-side receipt of a message that answered a
// delivered inbound event in the conversation that event came from. The App
// submits it only after the platform accepted the send; Core then checks the
// event, its delivery and the conversation before recording any verification.
type BotChannelReply struct {
	ResourceID     string `json:"resource_id"`
	InboundEventID string `json:"inbound_event_id"`
	ConversationID string `json:"conversation_id"`
	MessageID      string `json:"message_id"`
}

// BotChannelVerification is the durable evidence that one bound resource
// carried a real exchange: an inbound event of a declared type was delivered
// to the owning session, and that session answered in the same conversation.
// It is evidence of one observed exchange, never a claim about future ones.
type BotChannelVerification struct {
	AppID          string    `json:"app_id"`
	ResourceID     string    `json:"resource_id"`
	OwnerID        string    `json:"owner_id"`
	SessionID      string    `json:"session_id"`
	InboundEventID string    `json:"inbound_event_id"`
	ConversationID string    `json:"conversation_id"`
	MessageID      string    `json:"message_id"`
	VerifiedAt     time.Time `json:"verified_at"`
}

// BotChannelResource is one concrete channel resource and the three facts Core
// keeps apart: the provider supports the capability, this resource is bound to
// an owner, and a real two-way exchange has been verified.
type BotChannelResource struct {
	ResourceID   string                  `json:"resource_id"`
	Name         string                  `json:"name,omitempty"`
	OwnerID      string                  `json:"owner_id,omitempty"`
	Bound        bool                    `json:"bound"`
	Verified     bool                    `json:"verified"`
	Verification *BotChannelVerification `json:"verification,omitempty"`
}

// BotChannel is one App's bot-channel capability with its resources. Supported
// is the provider declaration, Modes names the conversation shapes it declares,
// and a resource's Bound and Verified facts never upgrade either on their own.
// Verified only applies when core is declared: the other modes carry no reply
// contract Core can prove.
type BotChannel struct {
	AppID             string               `json:"app_id"`
	AppName           string               `json:"app_name"`
	Supported         bool                 `json:"supported"`
	Modes             []string             `json:"modes"`
	InboundEventTypes []string             `json:"inbound_event_types,omitempty"`
	ConversationField string               `json:"conversation_field,omitempty"`
	DirectField       string               `json:"direct_field,omitempty"`
	DirectValues      []string             `json:"direct_values,omitempty"`
	Resources         []BotChannelResource `json:"resources"`
}

// BotChannelReplyRequest asks Core to authorize one outbound answer before the
// provider touches its platform. The App names the inbound event and the exact
// text it is about to send: the App identity and concrete resource are the ones
// the authenticated tool call was dispatched for, never fields the App can
// restate. Core persists the text with the claim, so a later attempt - after a
// restart or from a replacement session - resends that request instead of
// trusting newly supplied wording; only a claim the provider reported unsent may
// adopt new text, because nothing was created to duplicate.
type BotChannelReplyRequest struct {
	InboundEventID string `json:"inbound_event_id"`
	Content        string `json:"content,omitempty"`
}

// BotChannelReplyPlan is Core's authorization of one outbound answer. The
// provider must send exactly once, to ConversationID, with IdempotencyKey and
// the persisted Content, and only after this call returned without error.
// Replay reports that this event was already answered: no send may happen and
// MessageID is the accepted one. State names the fact the plan rests on, using
// the recorded claim states: "in_flight" (a fresh or reclaimed attempt),
// "resend_safe" (a previous attempt's outcome is unknown but the provider still
// guarantees deduplication), or "completed".
type BotChannelReplyPlan struct {
	AppID            string `json:"app_id"`
	ResourceID       string `json:"resource_id"`
	InboundEventID   string `json:"inbound_event_id"`
	InboundMessageID string `json:"inbound_message_id,omitempty"`
	ConversationID   string `json:"conversation_id"`
	IdempotencyKey   string `json:"idempotency_key"`
	// Content is the outbound text persisted with the claim. When it is
	// non-empty the provider must send it verbatim, even when it supplied
	// different text for this attempt.
	Content   string `json:"content,omitempty"`
	State     string `json:"state,omitempty"`
	Replay    bool   `json:"replay,omitempty"`
	MessageID string `json:"message_id,omitempty"`
}

// BotChannelReply states as Core records them. In-flight is set by the
// pre-flight; unsent is a provider's definite "nothing was created"; ambiguous
// is an attempt whose outcome was never recorded; completed carries a message id.
// ResendSafe is the one plan-only state: a new attempt was started over an
// ambiguous claim inside the provider's deduplication window.
const (
	BotChannelReplyStateInFlight   = "in_flight"
	BotChannelReplyStateUnsent     = "unsent"
	BotChannelReplyStateAmbiguous  = "ambiguous"
	BotChannelReplyStateCompleted  = "completed"
	BotChannelReplyStateResendSafe = "resend_safe"
)

// BotChannelAbandonment is the provider's report that a claimed send definitely
// never reached the platform, so the claim may be released for a safe retry.
// It must never be used for a transport failure whose outcome is unknown.
type BotChannelAbandonment struct {
	InboundEventID string `json:"inbound_event_id"`
	Reason         string `json:"reason,omitempty"`
}

// BotChannelResponder is implemented by a tool-call scope whose App declares
// bot_channel and whose tool is bound to one concrete resource. Prepare is the
// pre-flight a provider must pass before any send: it validates the inbound
// event, the caller's real wake delivery, the bound owner and the direct
// conversation, then claims the event exclusively for this responder.
type BotChannelResponder interface {
	PrepareBotChannelReply(ctx context.Context, req BotChannelReplyRequest) (BotChannelReplyPlan, error)
}

// BotChannelReplyAbandoner is implemented by a tool-call scope whose App
// declares bot_channel. It reports a definite non-send so the claim does not
// hold the event for a reply that will never exist; the idempotency key and the
// persisted request stay, so the next attempt is still the same message.
type BotChannelReplyAbandoner interface {
	AbandonBotChannelReply(ctx context.Context, abandonment BotChannelAbandonment) error
}

// BotChannelReplier is implemented by a tool-call scope whose App declares
// bot_channel. The caller is already bound: a receipt can never name a session,
// an owner or another App's resource. Recording a receipt creates no
// subscription, binds no resource and selects no runtime.
type BotChannelReplier interface {
	RecordBotChannelReply(ctx context.Context, receipt BotChannelReply) (BotChannelVerification, error)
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

// InboundFailure is why one raw inbound request was not admitted under a
// claiming App: no installed plugin claimed it, or the claiming App refused the
// payload. The reason vocabulary is the /webhook admission path's shared
// contract for the request it stages.
type InboundFailure struct {
	Reason string `json:"reason"`
	Detail string `json:"detail,omitempty"`
}

type Catalog interface {
	Apps() []App
	Validate(appID string, conditions []Condition) error
	Normalize(appID string, event Event) (Event, error)
	// RecognizeInbound probes the catalog for a claim on one raw inbound
	// request. A claim is returned as the plugin's normalized-candidate event;
	// nil with a failure means nothing admitted the payload.
	RecognizeInbound(context.Context, map[string]string, []byte) (*Event, InboundFailure)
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
	// RegistrationRevision is the stable digest of the immutable declaration that
	// claimed this runtime id. It is filled by the directory, changes only when
	// the declaration itself changes, and never moves on a reconnect, heartbeat
	// or online/offline transition.
	RegistrationRevision string `json:"registration_revision,omitempty"`
}

// RuntimeEvent is the event summary a creation request carries. It never carries
// the original body: a created session reads that through the ordinary event read
// path so the gateway keeps one source of truth for the payload.
type RuntimeEvent struct {
	ID         string    `json:"id"`
	AppID      string    `json:"app_id"`
	Type       string    `json:"type"`
	ResourceID string    `json:"resource_id,omitempty"`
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
