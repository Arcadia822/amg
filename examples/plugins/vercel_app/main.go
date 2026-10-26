// Command vercel_app serves the Vercel deployment-signals App over the AMG
// external plugin protocol (stdio JSON-RPC 2.0).
//
// The App is a read-only signal source: it recognizes official Vercel webhook
// bodies, normalizes them deterministically (no model call) and merges the
// current state of one project environment. It never acts on Vercel, never
// holds a token and never marks an event verified.
//
// Official shape this implementation is derived from:
//   - envelope and deployment payload fields: https://vercel.com/docs/webhooks/webhooks-api#payload
//   - deployment event types: https://vercel.com/docs/webhooks/webhooks-api#supported-event-types
//   - signature header (verified at the gateway boundary, see README):
//     https://vercel.com/docs/webhooks/webhooks-api#securing-webhooks
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	appID        = "vercel"
	pluginID     = "vercel"
	manifestFile = "plugin.json"

	protocolVersion = 1

	maxTitleRunes = 40
	maxBodyRunes  = 120

	// The official event type travels in this request header; the body must
	// agree with it when both are present. Signature material
	// (x-vercel-signature) never reaches this process: the gateway drops
	// credential headers before recognition, so verification can only happen
	// on the trusted inbound side (FAC-35), and this App never marks a source
	// verified itself.
	eventHeader = "x-vercel-event"
)

// deploymentStatuses maps each official deployment event type to the status
// word used in the deterministic summary.
var deploymentStatuses = map[string]string{
	"deployment.created":  "created",
	"deployment.ready":    "ready",
	"deployment.error":    "failed",
	"deployment.canceled": "canceled",
	"deployment.promoted": "promoted",
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type jsonRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// wireEvent mirrors the AMG event envelope on the plugin wire. Data stays a
// json.RawMessage so numeric ids and unknown keys are never re-encoded through
// float64; the response encoder splices those bytes instead of re-marshaling.
type wireEvent struct {
	AppID      string          `json:"app_id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel,omitempty"`
	DedupKey   string          `json:"dedup_key,omitempty"`
	MergeKey   string          `json:"merge_key,omitempty"`
	OccurredAt time.Time       `json:"occurred_at"`
	ReceivedAt time.Time       `json:"received_at"`
	Summary    wireSummary     `json:"summary"`
	Data       json.RawMessage `json:"data"`
	Source     wireSource      `json:"source"`
}

type wireSummary struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type wireSource struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers,omitempty"`
}

// webhookEnvelope is the official Vercel webhook payload envelope: type, id,
// createdAt, region and payload. Values are kept raw so nothing is coerced.
type webhookEnvelope struct {
	Type      string          `json:"type"`
	ID        json.RawMessage `json:"id"`
	CreatedAt json.RawMessage `json:"createdAt"`
	Region    json.RawMessage `json:"region"`
	Payload   json.RawMessage `json:"payload"`
}

// deploymentPayload models the documented payload fields of the deployment
// events. Pointer fields distinguish an absent/null value from a string.
type deploymentPayload struct {
	Project struct {
		ID *string `json:"id"`
	} `json:"project"`
	Target     *string `json:"target"`
	Deployment struct {
		ID   *string `json:"id"`
		Name *string `json:"name"`
		URL  *string `json:"url"`
		Meta struct {
			GitHubCommitSHA    *string `json:"githubCommitSha"`
			GitLabCommitSHA    *string `json:"gitlabCommitSha"`
			BitbucketCommitSHA *string `json:"bitbucketCommitSha"`
		} `json:"meta"`
	} `json:"deployment"`
}

// deploymentView is the derived, single-source projection the schema declares:
// delivery id, deployment id, project, environment, URL, commit and status.
// Summary, dedup key and merge scope all read these fields.
type deploymentView struct {
	EventType    string
	Status       string
	DeliveryID   string
	DeploymentID string
	ProjectID    string
	ProjectName  string
	Environment  string
	URL          string
	Commit       string
	OccurredAt   time.Time
	TimeKnown    bool
}

// retiredLimit bounds how many superseded deployment ids one project
// environment remembers. Vercel retries a delivery for at most 24 hours, so this
// covers the window a late signal can arrive in without letting a long-lived
// gateway accumulate deployment ids without bound.
const retiredLimit = 64

// slotState is the deployment that currently owns one project environment as
// observed by this plugin process, plus the deployments this environment has
// already replaced or proved older.
type slotState struct {
	deployment string
	at         time.Time
	atKnown    bool
	superseded map[string]bool
	retiredAt  []string
}

func (s *slotState) supersede(deployment string) {
	if deployment == "" || s.superseded[deployment] {
		return
	}
	if s.superseded == nil {
		s.superseded = make(map[string]bool)
	}
	s.superseded[deployment] = true
	s.retiredAt = append(s.retiredAt, deployment)
	if len(s.retiredAt) > retiredLimit {
		oldest := s.retiredAt[0]
		s.retiredAt = s.retiredAt[1:]
		delete(s.superseded, oldest)
	}
}

// orderState orders events per project environment so a late delivery of an
// older deployment can never claim the current-state notification.
type orderState struct {
	mu    sync.Mutex
	slots map[string]slotState
}

// decide reports whether one event composes the current state of its project
// environment. Only the deployment that owns the slot, or a deployment whose
// official event time is not older than the slot's, may update it. A later
// signal of a deployment this environment already replaced or proved older
// stays in history, so it can never overwrite the current state.
//
// authoritative skips the superseded veto: deployment.promoted is an explicit
// statement about what serves production traffic, not a late observation, so it
// may take the slot even when its build predates the current one. It is still
// time-ordered, which keeps a retried promotion from rolling the state back.
func (s *orderState) decide(scope, deployment string, at time.Time, atKnown, authoritative bool) (current bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.slots == nil {
		s.slots = make(map[string]slotState)
	}
	cur, tracked := s.slots[scope]
	if !tracked {
		s.slots[scope] = slotState{deployment: deployment, at: at, atKnown: atKnown}
		return true
	}
	if cur.deployment == deployment {
		// Every lifecycle event of the current deployment composes its state;
		// remember the newest known time of that deployment.
		if atKnown && (!cur.atKnown || at.After(cur.at)) {
			cur.at = at
			cur.atKnown = true
			s.slots[scope] = cur
		}
		return true
	}
	if cur.superseded[deployment] && !authoritative {
		return false
	}
	if !atKnown {
		// A signal without an official time cannot prove it is newer than a
		// current state whose time is known; it stays in history instead.
		if cur.atKnown {
			return false
		}
		// Neither side has a time: arrival order is the only evidence left.
	} else if cur.atKnown && at.Before(cur.at) {
		// An old event can never replace the current state; remember the
		// deployment as behind it so its later signals stay in history too.
		cur.supersede(deployment)
		s.slots[scope] = cur
		return false
	}
	cur.supersede(cur.deployment)
	s.slots[scope] = slotState{
		deployment: deployment,
		at:         at,
		atKnown:    atKnown,
		superseded: cur.superseded,
		retiredAt:  cur.retiredAt,
	}
	return true
}

func main() {
	state := &orderState{}
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 9<<20)

	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		var req jsonRPCRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}

		switch req.Method {
		case "initialize":
			writeFrame(frameFor(req.ID, marshalField(map[string]any{
				"protocol_version": protocolVersion,
				"plugin_id":        pluginID,
			})))

		case "apps":
			apps, err := loadApps(manifestFile)
			if err != nil {
				writeFrame(errorFrame(req.ID, -32603, err.Error()))
				break
			}
			writeFrame(frameFor(req.ID, singleLine(apps)))

		case "recognize":
			var p struct {
				Headers map[string]string `json:"headers"`
				Body    json.RawMessage   `json:"body"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				writeFrame(errorFrame(req.ID, -32602, "recognize params: "+err.Error()))
				break
			}
			ev, recognized := recognize(p.Headers, p.Body, state)
			if !recognized {
				writeFrame(frameFor(req.ID, []byte(`{"recognized":false}`)))
				break
			}
			writeFrame(frameFor(req.ID, recognizedResult(ev)))

		case "normalize":
			var p struct {
				AppID string    `json:"app_id"`
				Event wireEvent `json:"event"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				writeFrame(errorFrame(req.ID, -32602, "normalize params: "+err.Error()))
				break
			}
			ev, err := normalizeEvent(p.Event, state)
			if err != nil {
				writeFrame(errorFrame(req.ID, -32602, err.Error()))
				break
			}
			writeFrame(frameFor(req.ID, normalizedResult(ev)))

		case "shutdown":
			writeFrame(frameFor(req.ID, []byte(`{"ok":true}`)))
			return

		default:
			writeFrame(errorFrame(req.ID, -32601, "method not found"))
		}
	}
}

func writeFrame(frame []byte) {
	fmt.Println(string(frame))
}

// frameFor renders one JSON-RPC response frame around an already encoded
// result. The result is spliced, never re-marshaled, because json.Marshal
// compacts a json.RawMessage and would rewrite the forwarded payload bytes.
func frameFor(id int64, result []byte) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"jsonrpc":"2.0","id":`)
	buf.WriteString(strconv.FormatInt(id, 10))
	buf.WriteString(`,"result":`)
	buf.Write(result)
	buf.WriteByte('}')
	return buf.Bytes()
}

func errorFrame(id int64, code int, message string) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"jsonrpc":"2.0","id":`)
	buf.WriteString(strconv.FormatInt(id, 10))
	buf.WriteString(`,"error":`)
	buf.Write(marshalField(jsonRPCError{Code: code, Message: message}))
	buf.WriteByte('}')
	return buf.Bytes()
}

func recognizedResult(ev wireEvent) []byte {
	result := append([]byte(`{"recognized":true,"event":`), encodeEvent(ev)...)
	return append(result, '}')
}

func normalizedResult(ev wireEvent) []byte {
	result := append([]byte(`{"event":`), encodeEvent(ev)...)
	return append(result, '}')
}

// encodeEvent renders the event envelope on the wire. data is spliced rather
// than marshaled, so the payload bytes this process received are forwarded
// untouched.
func encodeEvent(ev wireEvent) []byte {
	var buf bytes.Buffer
	buf.WriteByte('{')
	first := true
	field := func(name string, raw []byte) {
		if !first {
			buf.WriteByte(',')
		}
		first = false
		buf.Write(marshalField(name))
		buf.WriteByte(':')
		buf.Write(raw)
	}
	field("app_id", marshalField(ev.AppID))
	if ev.Type != "" {
		field("type", marshalField(ev.Type))
	}
	if ev.Channel != "" {
		field("channel", marshalField(ev.Channel))
	}
	if ev.DedupKey != "" {
		field("dedup_key", marshalField(ev.DedupKey))
	}
	if ev.MergeKey != "" {
		field("merge_key", marshalField(ev.MergeKey))
	}
	field("occurred_at", marshalField(ev.OccurredAt))
	field("received_at", marshalField(ev.ReceivedAt))
	field("summary", marshalField(ev.Summary))
	if len(bytes.TrimSpace(ev.Data)) == 0 {
		field("data", []byte("null"))
	} else {
		field("data", singleLine(ev.Data))
	}
	field("source", marshalField(ev.Source))
	buf.WriteByte('}')
	return buf.Bytes()
}

func marshalField(value any) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		return []byte("null")
	}
	return raw
}

// singleLine keeps one spliced JSON value inside one protocol line. The frame
// transport is newline-delimited, so a raw value that carries line breaks is
// compacted (whitespace only; numbers and keys stay untouched). A value that is
// already one line is forwarded byte for byte.
func singleLine(raw []byte) []byte {
	if bytes.IndexAny(raw, "\n\r") < 0 {
		return raw
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return []byte("null")
	}
	return buf.Bytes()
}

// loadApps returns the App declarations exactly as the manifest stores them, so
// the schema and templates have one source and cannot drift from the catalog.
func loadApps(path string) (json.RawMessage, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var manifest struct {
		Apps json.RawMessage `json:"apps"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	apps := bytes.TrimSpace(manifest.Apps)
	if len(apps) == 0 || bytes.Equal(apps, []byte("null")) {
		return nil, fmt.Errorf("%s declares no apps", path)
	}
	return json.RawMessage(apps), nil
}

// recognize identifies an official Vercel deployment webhook. It requires the
// documented envelope shape: an official event type, a delivery id and a
// deployment payload carrying the deployment id. Anything else falls through to
// the generic webhook App, so a foreign body is never claimed as a Vercel event.
func recognize(headers map[string]string, body json.RawMessage, state *orderState) (wireEvent, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return wireEvent{}, false
	}

	var env webhookEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return wireEvent{}, false
	}
	if declared := headerValue(headers, eventHeader); declared != "" && declared != env.Type {
		return wireEvent{}, false
	}
	if _, ok := deploymentStatuses[env.Type]; !ok {
		return wireEvent{}, false
	}
	view, err := deriveEvent(env)
	if err != nil {
		return wireEvent{}, false
	}

	ev := wireEvent{
		AppID:      appID,
		Type:       view.EventType,
		OccurredAt: view.OccurredAt,
		ReceivedAt: time.Now().UTC(),
		Data:       append(json.RawMessage(nil), trimmed...),
		// never true: verified is the trusted inbound context's statement, not
		// this plugin's. FAC-35 owns signature verification.
		Source: wireSource{Platform: "vercel", Verified: false, Headers: headers},
	}
	normalized, err := normalizeEvent(ev, state)
	if err != nil {
		return ev, true
	}
	return normalized, true
}

// normalizeEvent derives the deterministic summary, the official delivery-id
// dedup key and the project-environment merge key of one deployment event.
func normalizeEvent(ev wireEvent, state *orderState) (wireEvent, error) {
	if len(bytes.TrimSpace(ev.Data)) == 0 {
		return ev, fmt.Errorf("event has no data to normalize")
	}
	var env webhookEnvelope
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		return ev, fmt.Errorf("vercel payload must be a JSON object: %w", err)
	}
	view, err := deriveEvent(env)
	if err != nil {
		return ev, err
	}

	ev.AppID = appID
	ev.Type = view.EventType
	if ev.DedupKey == "" {
		ev.DedupKey = "vercel:" + view.DeliveryID
	}
	if ev.Source.Platform == "" {
		ev.Source.Platform = "vercel"
	}

	stale := false
	mergeKey := ""
	if base := mergeScope(view); base != "" {
		authoritative := view.EventType == "deployment.promoted"
		if state.decide(base, view.DeploymentID, view.OccurredAt, view.TimeKnown, authoritative) {
			mergeKey = base
		} else {
			// Keep a superseded deployment visible in history without letting it
			// replace the current-state notification of the same environment.
			mergeKey = base + ":" + view.DeploymentID
			stale = true
		}
	}
	ev.MergeKey = mergeKey

	ev.Summary = buildSummary(view, stale)
	return ev, nil
}

// deriveEvent validates the official envelope and projects the fields the
// schema declares into one view. A payload missing the deployment id is not a
// Vercel deployment event.
func deriveEvent(env webhookEnvelope) (deploymentView, error) {
	status, ok := deploymentStatuses[env.Type]
	if !ok {
		return deploymentView{}, fmt.Errorf("unsupported event type %q", env.Type)
	}
	deliveryID, ok := scalarString(env.ID)
	if !ok || deliveryID == "" {
		return deploymentView{}, fmt.Errorf("missing webhook delivery id")
	}
	if len(bytes.TrimSpace(env.Payload)) == 0 {
		return deploymentView{}, fmt.Errorf("missing payload")
	}
	var payload deploymentPayload
	if err := json.Unmarshal(env.Payload, &payload); err != nil {
		return deploymentView{}, fmt.Errorf("payload is not the documented object: %w", err)
	}
	if deref(payload.Deployment.ID) == "" {
		return deploymentView{}, fmt.Errorf("payload.deployment.id is required")
	}

	environmentName := environment(payload.Target)
	if env.Type == "deployment.promoted" {
		// The official promoted event carries no payload.target: what it states
		// is that the deployment started serving production traffic.
		environmentName = "production"
	}
	view := deploymentView{
		EventType:    env.Type,
		Status:       status,
		DeliveryID:   deliveryID,
		DeploymentID: deref(payload.Deployment.ID),
		ProjectID:    deref(payload.Project.ID),
		ProjectName:  deref(payload.Deployment.Name),
		Environment:  environmentName,
		URL:          deref(payload.Deployment.URL),
		Commit: firstNonEmpty(
			deref(payload.Deployment.Meta.GitHubCommitSHA),
			deref(payload.Deployment.Meta.GitLabCommitSHA),
			deref(payload.Deployment.Meta.BitbucketCommitSHA),
		),
	}
	view.OccurredAt, view.TimeKnown = parseEventTime(env.CreatedAt)
	return view, nil
}

// mergeScope is the current-state target: one project environment. The project
// id is the platform identity; the deployment name (the project slug) is the
// documented fallback. A payload missing both has no merge scope, so it never
// claims to be any environment's current state.
func mergeScope(view deploymentView) string {
	project := view.ProjectID
	if project == "" {
		project = view.ProjectName
	}
	if project == "" {
		return ""
	}
	return "vercel:deployment:" + project + ":" + view.Environment
}

// environment maps the documented target to the environment half of the scope:
// production and staging keep their names, null (and any absent value) means a
// preview deployment.
func environment(target *string) string {
	value := ""
	if target != nil {
		value = strings.TrimSpace(*target)
	}
	if value == "" {
		return "preview"
	}
	return value
}

// buildSummary renders the deterministic summary. It never calls a model and
// never invents a fact: a missing URL, commit or project simply leaves that
// part out, and a superseded signal is marked stale.
func buildSummary(view deploymentView, stale bool) wireSummary {
	project := view.ProjectName
	if project == "" {
		project = view.ProjectID
	}
	if project == "" {
		project = "unknown project"
	}
	const staleMarker = " (stale)"
	title := fmt.Sprintf("[Vercel] %s %s %s", view.Status, project, view.Environment)
	if stale {
		// Reserve the marker's length before truncating the body of the title, so
		// a long project name can never push the stale fact out of the summary.
		title = truncateRunes(title, maxTitleRunes-len([]rune(staleMarker))) + staleMarker
	} else {
		title = truncateRunes(title, maxTitleRunes)
	}

	parts := make([]string, 0, 3)
	if view.URL != "" {
		parts = append(parts, view.URL)
	}
	if view.Commit != "" {
		parts = append(parts, "commit "+shortSHA(view.Commit))
	}
	if view.DeploymentID != "" {
		parts = append(parts, view.DeploymentID)
	}

	return wireSummary{
		Title: title,
		Body:  truncateRunes(strings.Join(parts, " "), maxBodyRunes),
	}
}

// parseEventTime reads the official createdAt value. Epoch milliseconds are
// parsed as an exact integer, never through float64, and an absent or
// unreadable value is reported as unknown instead of being replaced by now.
func parseEventTime(raw json.RawMessage) (time.Time, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return time.Time{}, false
	}
	if trimmed[0] == '"' {
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return time.Time{}, false
		}
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
			if parsed, err := time.Parse(layout, text); err == nil {
				return parsed.UTC(), true
			}
		}
		if millis, err := strconv.ParseInt(text, 10, 64); err == nil {
			return time.UnixMilli(millis).UTC(), true
		}
		return time.Time{}, false
	}
	var number json.Number
	if err := json.Unmarshal(trimmed, &number); err != nil {
		return time.Time{}, false
	}
	millis, err := number.Int64()
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(millis).UTC(), true
}

// scalarString returns a JSON string value, or a JSON number's exact digits.
// The digits are kept verbatim: a big numeric id must not lose precision.
func scalarString(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	var text string
	if err := json.Unmarshal(trimmed, &text); err == nil {
		return text, true
	}
	var number json.Number
	if err := json.Unmarshal(trimmed, &number); err == nil {
		return number.String(), true
	}
	return "", false
}

func headerValue(headers map[string]string, name string) string {
	for key, value := range headers {
		if strings.EqualFold(key, name) {
			return value
		}
	}
	return ""
}

func shortSHA(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func deref(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func truncateRunes(s string, max int) string {
	runes := []rune(s)
	if len(runes) <= max {
		return s
	}
	return string(runes[:max])
}
