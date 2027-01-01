package smokelib

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// ---------------------------------------------------------------------------
// read-only HTTP surface (exactly what the human UI reads)
// ---------------------------------------------------------------------------

func (e *env) uiBadges(session string) ([]wireAppBadge, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui badges HTTP %d: %s", status, errorText(body))
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(body, &badges); err != nil {
		return nil, fmt.Errorf("decode ui badges: %w (%s)", err, string(body))
	}
	return badges, nil
}

func (e *env) uiEvents(session, appID string, limit int) (wireEventPage, error) {
	path := fmt.Sprintf("/api/v1/subscribers/%s/apps/%s/events?limit=%d", session, appID, limit)
	status, body, err := e.getJSON(path, nil)
	if err != nil {
		return wireEventPage{}, err
	}
	if status >= 300 {
		return wireEventPage{}, fmt.Errorf("ui events HTTP %d: %s", status, errorText(body))
	}
	var page wireEventPage
	if err := json.Unmarshal(body, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode ui events: %w (%s)", err, string(body))
	}
	return page, nil
}

// uiEventsAuthorized reads one subscriber's App events with the documented bearer
// credential, so a protected App's page is read only by a request that may read it.
func (e *env) uiEventsAuthorized(session, appID string, limit int, bearer string) (wireEventPage, error) {
	path := fmt.Sprintf("/api/v1/subscribers/%s/apps/%s/events?limit=%d", session, appID, limit)
	status, body, err := e.getJSON(path, sessionBearerHeaders(session, bearer))
	if err != nil {
		return wireEventPage{}, err
	}
	if status >= 300 {
		return wireEventPage{}, fmt.Errorf("ui events HTTP %d: %s", status, errorText(body))
	}
	var page wireEventPage
	if err := json.Unmarshal(body, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode ui events: %w (%s)", err, string(body))
	}
	return page, nil
}

// appEvents reads one App's delivered events as the calling session through the
// agent tool path, which resolves the caller's own registered rules and the
// staging App (the UI route carries no session identity). A protected App's
// events still need their own credential, so the Inbox reads use
// receiveNamedInbox or retainNamedInbox.
func (e *env) appEvents(session, appID, scope string) (wireEventPage, error) {
	args := map[string]any{"app_id": appID, "limit": 50}
	if scope != "" {
		args["scope"] = scope
	}
	raw, err := e.tool(session, "amg_app", args)
	if err != nil {
		return wireEventPage{}, err
	}
	var page wireEventPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return wireEventPage{}, fmt.Errorf("decode app events: %w (%s)", err, string(raw))
	}
	return page, nil
}

// openEvent reads one event through the agent amg_open path and returns the
// event JSON it discloses, exactly as a model would see it.
func (e *env) openEvent(session, eventID string) (wireEvent, error) {
	raw, err := e.tool(session, "amg_open", map[string]any{"event_id": eventID})
	if err != nil {
		return wireEvent{}, err
	}
	var open wireOpen
	if err := json.Unmarshal(raw, &open); err != nil {
		return wireEvent{}, fmt.Errorf("decode amg_open: %w (%s)", err, string(raw))
	}
	var event wireEvent
	if err := json.Unmarshal([]byte(open.Content), &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode opened event: %w (%s)", err, open.Content)
	}
	return event, nil
}

// openEventAuthorized reads one event through amg_open with a receiver
// credential, which is the only way a protected App's event opens.
func (e *env) openEventAuthorized(session, eventID, bearer string) (wireEvent, error) {
	raw, err := e.toolAuthorizedValue(session, "amg_open", map[string]any{"event_id": eventID}, bearer)
	if err != nil {
		return wireEvent{}, err
	}
	var open wireOpen
	if err := json.Unmarshal(raw, &open); err != nil {
		return wireEvent{}, fmt.Errorf("decode amg_open: %w (%s)", err, string(raw))
	}
	var event wireEvent
	if err := json.Unmarshal([]byte(open.Content), &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode opened event: %w (%s)", err, open.Content)
	}
	return event, nil
}

// appBadges reads the per-App unread counts as the calling session through the
// agent tool path, so a badge reflects the events that session's own rules
// delivered.
func (e *env) appBadges(session string) ([]wireAppBadge, error) {
	raw, err := e.tool(session, "amg_apps", nil)
	if err != nil {
		return nil, err
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(raw, &badges); err != nil {
		return nil, fmt.Errorf("decode app badges: %w (%s)", err, string(raw))
	}
	return badges, nil
}

// uiBadgesAuthorized reads the per-App unread counts one request may actually
// see: a protected App the request cannot read is absent from the list, never
// present with a zero count.
func (e *env) uiBadgesAuthorized(session, bearer string) ([]wireAppBadge, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/apps", sessionBearerHeaders(session, bearer))
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui badges HTTP %d: %s", status, errorText(body))
	}
	var badges []wireAppBadge
	if err := json.Unmarshal(body, &badges); err != nil {
		return nil, fmt.Errorf("decode ui badges: %w (%s)", err, string(body))
	}
	return badges, nil
}

// bearerHeaders renders one request's documented credential as its only
// transport: the Authorization header. An empty credential adds no header.
func bearerHeaders(bearer string) map[string]string {
	if strings.TrimSpace(bearer) == "" {
		return nil
	}
	return map[string]string{"Authorization": "Bearer " + bearer}
}

// sessionBearerHeaders is the authentication one profile-bound read needs: the
// bearer proves possession of the instance and the session header names the
// registered profile the binding is compared against. A token alone cannot say
// which profile is reading.
func sessionBearerHeaders(session, bearer string) map[string]string {
	headers := bearerHeaders(bearer)
	if strings.TrimSpace(session) == "" {
		return headers
	}
	if headers == nil {
		headers = map[string]string{}
	}
	headers["X-AMG-Session-ID"] = session
	return headers
}

func (e *env) uiDetail(session, eventID string) (wireDetail, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/events/"+eventID, nil)
	if err != nil {
		return wireDetail{}, err
	}
	if status >= 300 {
		return wireDetail{}, fmt.Errorf("ui detail HTTP %d: %s", status, errorText(body))
	}
	var detail wireDetail
	if err := json.Unmarshal(body, &detail); err != nil {
		return wireDetail{}, fmt.Errorf("decode ui detail: %w (%s)", err, string(body))
	}
	return detail, nil
}

func (e *env) uiNotifications(session string) ([]wireNotification, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/notifications", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui notifications HTTP %d: %s", status, errorText(body))
	}
	var list []wireNotification
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode ui notifications: %w (%s)", err, string(body))
	}
	return list, nil
}

func (e *env) uiTriggers(session string) ([]wireTrigger, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/triggers", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui triggers HTTP %d: %s", status, errorText(body))
	}
	var list []wireTrigger
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode ui triggers: %w (%s)", err, string(body))
	}
	return list, nil
}

func (e *env) uiSubscriptions(session string) ([]wireSubscription, error) {
	status, body, err := e.getJSON("/api/v1/subscribers/"+session+"/rules", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui subscriptions HTTP %d: %s", status, errorText(body))
	}
	var wrapper wireSubscriptions
	if err := json.Unmarshal(body, &wrapper); err != nil {
		return nil, fmt.Errorf("decode ui subscriptions: %w (%s)", err, string(body))
	}
	return wrapper.Subscriptions, nil
}

func (e *env) uiApps() ([]wireApp, error) {
	status, body, err := e.getJSON("/api/v1/apps", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui apps HTTP %d: %s", status, errorText(body))
	}
	var apps []wireApp
	if err := json.Unmarshal(body, &apps); err != nil {
		return nil, fmt.Errorf("decode ui apps: %w (%s)", err, string(body))
	}
	return apps, nil
}

func (e *env) uiPlugins() ([]wirePlugin, error) {
	status, body, err := e.getJSON("/api/v1/plugins", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui plugins HTTP %d: %s", status, errorText(body))
	}
	var plugins []wirePlugin
	if err := json.Unmarshal(body, &plugins); err != nil {
		return nil, fmt.Errorf("decode ui plugins: %w (%s)", err, string(body))
	}
	return plugins, nil
}

func (e *env) uiSubscribers() ([]wireSubscriber, error) {
	status, body, err := e.getJSON("/api/v1/subscribers", nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("ui subscribers HTTP %d: %s", status, errorText(body))
	}
	var subs []wireSubscriber
	if err := json.Unmarshal(body, &subs); err != nil {
		return nil, fmt.Errorf("decode ui subscribers: %w (%s)", err, string(body))
	}
	return subs, nil
}

// ---------------------------------------------------------------------------
// convenience
// ---------------------------------------------------------------------------

func badgeFor(badges []wireAppBadge, appID string) (int, bool) {
	for _, b := range badges {
		if b.App.ID == appID {
			return b.UnreadCount, true
		}
	}
	return 0, false
}

func findEvent(page wireEventPage, eventID string) (wireEventRow, bool) {
	for _, row := range page.Events {
		if row.ID == eventID {
			return row, true
		}
	}
	return wireEventRow{}, false
}

func hasEvent(page wireEventPage, eventID string) bool {
	_, ok := findEvent(page, eventID)
	return ok
}

func notificationFor(list []wireNotification, eventID string) (wireNotification, bool) {
	for _, n := range list {
		if n.EventID == eventID {
			return n, true
		}
	}
	return wireNotification{}, false
}

func triggerFor(list []wireTrigger, eventID, subscriptionID string) (wireTrigger, bool) {
	for _, t := range list {
		if t.EventID != eventID {
			continue
		}
		if subscriptionID == "" || t.SubscriptionID == subscriptionID {
			return t, true
		}
	}
	return wireTrigger{}, false
}

// postWebhook posts one payload to the inbound boundary. The gateway runs no
// inbound signature verification, so the headers a scenario names are exactly what
// it sends: a delivery is accepted whether or not it carries signature material.
func (e *env) postWebhook(body map[string]any, headers map[string]string) (wireEvent, int, []byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return wireEvent{}, 0, nil, err
	}
	status, respBody, err := e.do(http.MethodPost, "/webhook", raw, headers)
	if err != nil {
		return wireEvent{}, status, respBody, err
	}
	if status >= 300 {
		return wireEvent{}, status, respBody, fmt.Errorf("webhook rejected with HTTP %d: %s", status, errorText(respBody))
	}
	var ev wireEvent
	if err := json.Unmarshal(respBody, &ev); err != nil {
		return wireEvent{}, status, respBody, fmt.Errorf("decode webhook response: %w (%s)", err, string(respBody))
	}
	return ev, status, respBody, nil
}

// registration builds a session registration body. launch_settings carries the
// inherited harness/workspace/args; launch_bound marks a plugin-bound session
// whose registered context the gateway enforces; owner_id is the stable
// identity when the caller supplies one.
func (e *env) registration(id, title, owner, harness, workspace string, args []string, bound bool) map[string]any {
	if harness == "" {
		harness = "omp"
	}
	if workspace == "" {
		workspace = e.workspace
	}
	settings := map[string]any{"harness": harness, "workspace": workspace}
	if len(args) > 0 {
		settings["args"] = args
	}
	payload := map[string]any{
		"id":              id,
		"kind":            "session",
		"title":           title,
		"status":          "active",
		"connected":       true,
		"launch_settings": settings,
	}
	if owner != "" {
		payload["owner_id"] = owner
	}
	if bound {
		payload["launch_bound"] = true
	}
	return payload
}

// registrationWithSettings builds a registration body with an explicit
// launch_settings object (and optional owner), so a conflicting reconnect can
// be sent to the real route.
func (e *env) registrationWithSettings(id, title string, settings map[string]any, owner string) map[string]any {
	payload := map[string]any{
		"id":              id,
		"kind":            "session",
		"title":           title,
		"status":          "active",
		"connected":       true,
		"launch_settings": settings,
	}
	if owner != "" {
		payload["owner_id"] = owner
	}
	return payload
}

// registerSessionRaw sends the harness session registration and returns the
// raw status so refusals (for example an ended session id) can be asserted.
func (e *env) registerSessionRaw(id, title string) (int, []byte, error) {
	return e.postJSON("/api/v1/sessions", e.registration(id, title, "", "", "", nil, false), nil)
}

// registerSessionBody sends an explicit registration body, so launch_settings
// conflicts and owner replacement can be asserted against the real route.
func (e *env) registerSessionBody(payload map[string]any) (int, []byte, error) {
	return e.postJSON("/api/v1/sessions", payload, nil)
}

func (e *env) registerOwnedSession(id, title, owner, harness, workspace string, bound bool) (wireSubscriber, error) {
	status, body, err := e.postJSON("/api/v1/sessions", e.registration(id, title, owner, harness, workspace, nil, bound), nil)
	if err != nil {
		return wireSubscriber{}, err
	}
	if status >= 300 {
		return wireSubscriber{}, fmt.Errorf("register session HTTP %d: %s", status, errorText(body))
	}
	var sub wireSubscriber
	if err := json.Unmarshal(body, &sub); err != nil {
		return wireSubscriber{}, fmt.Errorf("decode session: %w (%s)", err, string(body))
	}
	return sub, nil
}

func (e *env) registerSession(id, title string) (wireSubscriber, error) {
	return e.registerOwnedSession(id, title, "", "", "", false)
}

func (e *env) endSession(id string) error {
	status, body, err := e.postJSON("/api/v1/sessions/"+id+"/end", map[string]any{}, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("end session HTTP %d: %s", status, errorText(body))
	}
	return nil
}

func (e *env) subscribe(session string, args map[string]any) (wireSubscription, error) {
	raw, err := e.tool(session, "amg_subscribe", args)
	if err != nil {
		return wireSubscription{}, err
	}
	var sub wireSubscription
	if err := json.Unmarshal(raw, &sub); err != nil {
		return wireSubscription{}, fmt.Errorf("decode subscription: %w (%s)", err, string(raw))
	}
	return sub, nil
}

// toolWithHeaders calls a tool with custom request headers (such as Idempotency-Key).
func (e *env) toolWithHeaders(session, name string, args any, extraHeaders map[string]string) (int, json.RawMessage, error) {
	if args == nil {
		args = map[string]any{}
	}
	headers := map[string]string{}
	if session != "" {
		headers["X-AMG-Session-ID"] = session
	}
	for k, v := range extraHeaders {
		headers[k] = v
	}
	status, body, err := e.postJSON("/api/v1/tools/"+name, args, headers)
	if err != nil {
		return 0, nil, err
	}
	if status >= 300 {
		return status, nil, fmt.Errorf("HTTP %d: %s", status, errorText(body))
	}
	return status, body, nil
}

// toolWithOp calls a tool with an Idempotency-Key header representing the transport operation identity.
func (e *env) toolWithOp(session, name string, args any, opID string) (json.RawMessage, error) {
	headers := map[string]string{}
	if opID != "" {
		headers["Idempotency-Key"] = opID
	}
	_, raw, err := e.toolWithHeaders(session, name, args, headers)
	return raw, err
}

// sendMessage publishes a direct or channel message through the real tool and
// returns the created event.
func (e *env) sendMessage(session string, args map[string]any) (wireEvent, error) {
	raw, err := e.tool(session, "amg_send", args)
	if err != nil {
		return wireEvent{}, err
	}
	var event wireEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode sent message: %w (%s)", err, string(raw))
	}
	return event, nil
}

// sendMessageWithOp publishes a message with an Idempotency-Key transport header.
func (e *env) sendMessageWithOp(session string, args map[string]any, opID string) (wireEvent, error) {
	raw, err := e.toolWithOp(session, "amg_send", args, opID)
	if err != nil {
		return wireEvent{}, err
	}
	var event wireEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return wireEvent{}, fmt.Errorf("decode sent message: %w (%s)", err, string(raw))
	}
	return event, nil
}

// unsubscribe cancels one subscription through the real caller-scoped tool.
func (e *env) unsubscribe(session, id string) error {
	_, err := e.tool(session, "amg_unsubscribe", map[string]any{subscribeIDArg: id})
	return err
}

// toolSubscriptions reads the subscriptions the calling session can manage.
func (e *env) toolSubscriptions(session string) ([]wireSubscription, error) {
	raw, err := e.tool(session, "amg_subscriptions", nil)
	if err != nil {
		return nil, err
	}
	var list []wireSubscription
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decode amg_subscriptions: %w (%s)", err, string(raw))
	}
	return list, nil
}

// allSubscriptions reads the admin management route, optionally filtered by
// owner_id.
func (e *env) allSubscriptions(owner string) ([]wireSubscription, error) {
	path := "/api/v1/subscriptions"
	if owner != "" {
		path += "?owner_id=" + owner
	}
	status, body, err := e.getJSON(path, nil)
	if err != nil {
		return nil, err
	}
	if status >= 300 {
		return nil, fmt.Errorf("subscriptions HTTP %d: %s", status, errorText(body))
	}
	var list []wireSubscription
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("decode subscriptions: %w (%s)", err, string(body))
	}
	return list, nil
}

// subscriptionByID finds one record in the admin list.
func (e *env) subscriptionByID(id string) (wireSubscription, bool, error) {
	list, err := e.allSubscriptions("")
	if err != nil {
		return wireSubscription{}, false, err
	}
	for _, sub := range list {
		if sub.ID == id {
			return sub, true, nil
		}
	}
	return wireSubscription{}, false, nil
}

// toolSchema reads one /api/v1/tool-schemas entry and returns both the decoded
// entry and its raw JSON, so both structure and declared values can be checked.
func (e *env) toolSchema(name string) (map[string]any, string, error) {
	status, body, err := e.getJSON("/api/v1/tool-schemas", nil)
	if err != nil {
		return nil, "", err
	}
	if status >= 300 {
		return nil, "", fmt.Errorf("tool-schemas HTTP %d: %s", status, errorText(body))
	}
	var entries []map[string]any
	if err := json.Unmarshal(body, &entries); err != nil {
		return nil, "", fmt.Errorf("decode tool-schemas: %w (%s)", err, string(body))
	}
	for _, entry := range entries {
		if entry["name"] == name {
			raw, err := json.Marshal(entry)
			if err != nil {
				return nil, "", err
			}
			return entry, string(raw), nil
		}
	}
	return nil, "", fmt.Errorf("tool %q is not declared by /api/v1/tool-schemas", name)
}

func eqCondition(path string, value any) map[string]any {
	return map[string]any{"path": path, "op": "eq", "value": value}
}

// opCondition builds a filter with an explicit operator; the value is encoded as
// JSON exactly as given, so exists keeps a boolean and gte/lte keep a number.
func opCondition(path, op string, value any) map[string]any {
	return map[string]any{"path": path, "op": op, "value": value}
}

// conditionsToFilters rewrites declared or expanded conditions into the unified
// filter input shape, preserving path, operator and value exactly. It returns
// nil when any value cannot be re-encoded, so a partial rewrite is never sent.
func conditionsToFilters(conditions []wireCondition) []any {
	if len(conditions) == 0 {
		return nil
	}
	filters := make([]any, 0, len(conditions))
	for _, cond := range conditions {
		var value any
		if err := json.Unmarshal(cond.Value, &value); err != nil {
			return nil
		}
		filters = append(filters, map[string]any{"path": cond.Path, "op": cond.Op, "value": value})
	}
	return filters
}

// ---------------------------------------------------------------------------
// unified subscription request builders
//
// One place names the wire contract: app is required, mode defaults to
// in-session, filters are strict eq/in with AND semantics, enable-notify
// defaults to false, and new-session-setup is valid only for mode=new-session
// with a non-empty instruction and a resolvable harness/workspace.
// ---------------------------------------------------------------------------

const (
	subscribeAppArg        = "app"
	subscribeModeArg       = "mode"
	subscribeFiltersArg    = "filters"
	subscribeNotifyArg     = "enable-notify"
	subscribeSetupArg      = "new-session-setup"
	subscribeChannelArg    = "channel"
	subscribeBehaviorsArg  = "behaviors"
	subscribeIDArg         = "subscription_id"
	subscribeOwnerArg      = "owner_id"
	subscriptionEnabledArg = "enabled"

	modeInSession  = "in-session"
	modeNewSession = "new-session"
)

// legacySubscriptionKeys are the removed wire names. A unified record must not
// carry them.
var legacySubscriptionKeys = []string{"app_id", "conditions", "notify", "session_id", "agent_id", "rule_id", "instruction", "persistent_rules"}

// setupArg builds the resolved new-session launch snapshot input. The Runtime is
// the execution target and is a required field of every newly created snapshot.
func setupArg(runtimeID, harness, workspace, instruction string) map[string]any {
	return map[string]any{
		"runtime":     runtimeID,
		"harness":     harness,
		"workspace":   workspace,
		"instruction": instruction,
	}
}

// setupArgWithoutRuntime builds a snapshot that deliberately omits the required
// Runtime target, used only to prove the creation-time rejection.
func setupArgWithoutRuntime(harness, workspace, instruction string) map[string]any {
	return map[string]any{"harness": harness, "workspace": workspace, "instruction": instruction}
}

// inSessionArgs builds an in-session subscription request.
func inSessionArgs(app string, enableNotify bool, filters []any) map[string]any {
	args := map[string]any{subscribeAppArg: app, subscribeNotifyArg: enableNotify}
	if len(filters) > 0 {
		args[subscribeFiltersArg] = filters
	}
	return args
}

// newSessionArgs builds a new-session subscription request with an explicit
// resolved setup, including the Runtime that owns session creation.
func newSessionArgs(app string, filters []any, runtimeID, harness, workspace, instruction string, enableNotify bool) map[string]any {
	args := map[string]any{
		subscribeAppArg:    app,
		subscribeModeArg:   modeNewSession,
		subscribeNotifyArg: enableNotify,
		subscribeSetupArg:  setupArg(runtimeID, harness, workspace, instruction),
	}
	if len(filters) > 0 {
		args[subscribeFiltersArg] = filters
	}
	return args
}

// durableNewSessionBody builds a durable new-session row body, used by the
// config file and the admin/CLI management route.
func durableNewSessionBody(owner, app string, filters []any, enabled, enableNotify bool, runtimeID, harness, workspace, instruction string) map[string]any {
	body := map[string]any{
		subscribeOwnerArg:      owner,
		subscribeModeArg:       modeNewSession,
		subscribeAppArg:        app,
		subscriptionEnabledArg: enabled,
		subscribeNotifyArg:     enableNotify,
		subscribeSetupArg:      setupArg(runtimeID, harness, workspace, instruction),
	}
	if len(filters) > 0 {
		body[subscribeFiltersArg] = filters
	}
	return body
}

// subscriptionHas reports whether the list holds that subscription id.
func subscriptionHas(list []wireSubscription, id string) bool {
	for _, sub := range list {
		if sub.ID == id {
			return true
		}
	}
	return false
}

// subscriptionIDs returns the sorted ids of a managed subscription list.
func subscriptionIDs(list []wireSubscription) []string {
	ids := make([]string, 0, len(list))
	for _, sub := range list {
		ids = append(ids, sub.ID)
	}
	sort.Strings(ids)
	return ids
}

// ---------------------------------------------------------------------------
// forwarder endpoint env discovery
// ---------------------------------------------------------------------------

var (
	envCallRe   = regexp.MustCompile(`Getenv\("[A-Za-z0-9_]+"\)`)
	envNameRe   = regexp.MustCompile(`"([A-Za-z0-9_]+)"`)
	fallbackEnv = []string{"SLACK_WEBHOOK_URL", "WEBHOOK_URL", "AMG_FORWARD_URL", "AMG_WEBHOOK_URL", "FORWARD_URL", "SLACK_FORWARD_URL", "ENDPOINT_URL", "AMG_ENDPOINT_URL"}
)

// providerEnvNames finds every environment variable a plugin reads, plus any
// key its manifest declares. It is a best-effort discovery over repository
// files: no plugin source is imported. No provider-specific key is hardcoded as
// a requirement.
func providerEnvNames(dir string) []string {
	seen := map[string]bool{}
	var names []string
	add := func(name string) {
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}

	entries, err := os.ReadDir(dir)
	if err == nil {
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
			if err != nil {
				continue
			}
			for _, call := range envCallRe.FindAllString(string(raw), -1) {
				for _, match := range envNameRe.FindAllStringSubmatch(call, -1) {
					add(match[1])
				}
			}
		}
	}

	raw, err := os.ReadFile(filepath.Join(dir, "plugin.json"))
	if err == nil {
		var manifest struct {
			Env map[string]string `json:"env"`
		}
		if json.Unmarshal(raw, &manifest) == nil {
			keys := make([]string, 0, len(manifest.Env))
			for key := range manifest.Env {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				add(key)
			}
		}
	}

	sort.Strings(names)
	return names
}

// forwardEndpointEnvNames finds every environment variable the forwarding
// example reads, plus any endpoint key its manifest declares.
func forwardEndpointEnvNames(dir string) []string {
	seen := map[string]bool{}
	var names []string
	for _, name := range providerEnvNames(dir) {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	for _, name := range fallbackEnv {
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// providerSessionEnvNames lists the session-scope variables a provider reads, so
// a prerequisite or a scope report can name them without hardcoding one
// provider's spelling. Names come from the provider's own sources and manifest.
func providerSessionEnvNames(dir string) []string {
	names := []string{}
	for _, name := range providerEnvNames(dir) {
		if strings.Contains(name, "SESSION") {
			names = append(names, name)
		}
	}
	return names
}

// runtimeProviderEnv derives the per-run environment this run sets for the
// selected Runtime provider: a native session scope, an owned 0600 journal path
// and the repository OMP extension path. The variable names come from the
// provider's own sources, so nothing provider-specific is hardcoded. A variable
// the provider manifest declares, or that the ambient environment already
// carries, is authoritative and is never overridden here: an operator who ships
// a manifest naming its own session, journal or extension — or exports that
// scope before the run — keeps exactly those values. A run that targets another
// provider injects nothing and inherits the ambient environment.
func runtimeProviderEnv(dir, journalBase, extPath, session string, manifestEnv map[string]string) map[string]string {
	env := map[string]string{}
	if dir == "" {
		return env
	}
	for _, name := range providerEnvNames(dir) {
		if strings.TrimSpace(manifestEnv[name]) != "" || strings.TrimSpace(os.Getenv(name)) != "" {
			continue
		}
		switch {
		case strings.Contains(name, "SESSION"):
			env[name] = session
		case strings.Contains(name, "JOURNAL"):
			env[name] = filepath.Join(journalBase, session+".journal")
		case strings.Contains(name, "EXTENSION"):
			env[name] = extPath
		}
	}
	return env
}

// runtimeSessionName is the unique native session this run owns. It never
// reuses a user session name and is scoped to the run's own temporary root.
func runtimeSessionName(root string) string {
	sum := sha256.Sum256([]byte(root))
	return "amg-smoke-" + hex.EncodeToString(sum[:4])
}
