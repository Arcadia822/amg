// Command sentry_app is the installable Sentry issue alert plugin.
//
// It speaks the AMG stdio JSON-RPC plugin protocol and derives every app
// declaration (schema, templates, delivery) from plugin.json, which is embedded
// at build time: the manifest is the single source of truth for the app.
//
// It only translates Sentry issue webhooks into AMG events; it never polls the
// Sentry API, verifies signatures, or stores a Sentry credential. Signature
// verification is the inbound layer's job (FAC-35), and the gateway strips
// signature headers before a plugin ever sees them, so every event this plugin
// produces carries source.verified=false.
package main

import (
	"bufio"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

//go:embed plugin.json
var manifestJSON []byte

// Sentry issue actions and substatuses, from the official integration platform
// documentation (docs.sentry.io: issue webhooks expose action created /
// resolved / assigned / archived / unresolved, and substatus new / ongoing /
// escalating / regressed / archived_*). A regression is an unresolved action
// whose substatus is "regressed".
const (
	actionCreated    = "created"
	actionResolved   = "resolved"
	actionUnresolved = "unresolved"

	substatusRegressed = "regressed"

	typeCreated   = "issue.created"
	typeRegressed = "issue.regressed"
	typeResolved  = "issue.resolved"
)

const (
	maxTitleRunes = 40
	maxBodyRunes  = 120
)

type manifest struct {
	ID              string          `json:"id"`
	ProtocolVersion int             `json:"protocol_version"`
	Apps            json.RawMessage `json:"apps"`
}

type jsonrpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type jsonrpcResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Result  any    `json:"result,omitempty"`
	Error   any    `json:"error,omitempty"`
}

// issueWebhook is the documented Sentry issue webhook payload. Only the fields
// the plugin translates are typed here; the raw body is kept verbatim in the
// event data so nothing is pruned.
type issueWebhook struct {
	Action string `json:"action"`
	Data   struct {
		Issue issueDetail `json:"issue"`
	} `json:"data"`
}

type issueDetail struct {
	ID        string `json:"id"`
	ShortID   string `json:"shortId"`
	Title     string `json:"title"`
	Culprit   string `json:"culprit"`
	Level     string `json:"level"`
	Status    string `json:"status"`
	Substatus string `json:"substatus"`
	LastSeen  string `json:"lastSeen"`
	Project   struct {
		Slug string `json:"slug"`
	} `json:"project"`
	Metadata struct {
		Title string `json:"title"`
		Value string `json:"value"`
	} `json:"metadata"`
}

// eventEnvelope mirrors model.Event on the wire. Data stays raw so a large id
// or a long decimal in the Sentry payload is stored exactly as received.
type eventEnvelope struct {
	ID         string          `json:"id,omitempty"`
	AppID      string          `json:"app_id"`
	Type       string          `json:"type"`
	Channel    string          `json:"channel,omitempty"`
	DedupKey   string          `json:"dedup_key,omitempty"`
	MergeKey   string          `json:"merge_key,omitempty"`
	OccurredAt time.Time       `json:"occurred_at"`
	ReceivedAt time.Time       `json:"received_at"`
	Summary    eventSummary    `json:"summary"`
	Data       json.RawMessage `json:"data"`
	Source     eventSource     `json:"source"`
}

type eventSummary struct {
	Title string `json:"title"`
	Body  string `json:"body"`
}

type eventSource struct {
	Platform string            `json:"platform"`
	Verified bool              `json:"verified"`
	Headers  map[string]string `json:"headers,omitempty"`
}

// eventTypeFor maps a documented Sentry action and substatus onto an AMG event
// type. Only the three states the app declares are translated; any other
// documented action falls back to the generic webhook app instead of inventing
// an event type the schema does not declare.
func eventTypeFor(action, substatus string) (string, bool) {
	switch action {
	case actionCreated:
		return typeCreated, true
	case actionResolved:
		return typeResolved, true
	case actionUnresolved:
		if substatus == substatusRegressed {
			return typeRegressed, true
		}
	}
	return "", false
}

func headerValue(headers map[string]string, name string) (string, bool) {
	for key, value := range headers {
		if strings.EqualFold(key, name) {
			return value, true
		}
	}
	return "", false
}

// safeHeaders drops credential material before it can be persisted in the event
// source. The gateway already strips these, so this only protects a direct
// plugin call; it never stands in for signature verification.
func safeHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	safe := make(map[string]string, len(headers))
	for key, value := range headers {
		lower := strings.ToLower(key)
		credential := false
		for _, marker := range []string{"signature", "secret", "token", "authorization", "cookie", "credential", "api-key", "apikey", "bearer"} {
			if strings.Contains(lower, marker) {
				credential = true
				break
			}
		}
		if !credential {
			safe[key] = value
		}
	}
	return safe
}

// decodeIssue parses the raw body as a documented issue webhook. It requires the
// issue id because every merge and dedup key is anchored on it.
func decodeIssue(raw json.RawMessage) (issueWebhook, error) {
	var webhook issueWebhook
	if err := json.Unmarshal(raw, &webhook); err != nil {
		return webhook, fmt.Errorf("decode Sentry issue webhook: %w", err)
	}
	if webhook.Data.Issue.ID == "" {
		return webhook, fmt.Errorf("Sentry issue webhook carries no issue id")
	}
	return webhook, nil
}

// recognizeEvent returns the AMG event for a Sentry issue webhook, or false when
// the request is not one of the translated issue states.
func recognizeEvent(headers map[string]string, body json.RawMessage) (map[string]any, bool) {
	if resource, ok := headerValue(headers, "Sentry-Hook-Resource"); ok && resource != "issue" {
		return nil, false
	}

	webhook, err := decodeIssue(body)
	if err != nil {
		return nil, false
	}
	// Without a resource header (a relay may drop it) the documented issue
	// payload shape and a translated action are what identify the request.
	typ, ok := eventTypeFor(webhook.Action, webhook.Data.Issue.Substatus)
	if !ok {
		return nil, false
	}

	now := time.Now().UTC()
	event := map[string]any{
		"app_id":      "sentry",
		"type":        typ,
		"occurred_at": now,
		"received_at": now,
		"data":        body,
		"source": map[string]any{
			"platform": "sentry",
			"verified": false,
			"headers":  safeHeaders(headers),
		},
	}
	return event, true
}

// normalizeEvent derives the summary and the merge/dedup identity. The merge key
// is the source's own grouping identity (the Sentry issue id): Sentry groups
// events into issues by fingerprint, and the documented issue payload exposes no
// raw fingerprint, so the issue id is the stable identity every state change of
// one issue shares. The dedup key is the delivery identity and never the issue
// state: a replay of the same delivery repeats its identity and resolves to the
// same event, while a genuine new transition (a later regression, or a
// resolution after a manual reopen) is its own delivery and therefore its own
// event. A request that carries no delivery identity is not deduplicated at all,
// because every state-derived key conflates a replay with a real transition:
// resolved, reopened and resolved again share action, substatus and lastSeen, so
// such a key would silently drop the second resolution. The plugin prefers a
// wrong-direction failure - storing a retried delivery twice - over losing a real
// state change.
func normalizeEvent(event eventEnvelope) (eventEnvelope, error) {
	webhook, err := decodeIssue(event.Data)
	if err != nil {
		return event, err
	}
	typ, ok := eventTypeFor(webhook.Action, webhook.Data.Issue.Substatus)
	if !ok {
		return event, fmt.Errorf("unsupported Sentry issue action %q (substatus %q)", webhook.Action, webhook.Data.Issue.Substatus)
	}
	event.Type = typ

	issue := webhook.Data.Issue
	event.MergeKey = "sentry:issue:" + issue.ID

	if delivery := deliveryIdentity(event.Source.Headers); delivery != "" {
		event.DedupKey = strings.Join([]string{"sentry", "issue", issue.ID, "delivery", delivery}, ":")
	} else {
		event.DedupKey = ""
	}

	event.Summary = eventSummary{
		Title: truncateRunes(summaryTitle(typ, issue), maxTitleRunes),
		Body:  truncateRunes(summaryBody(issue), maxBodyRunes),
	}
	return event, nil
}

// deliveryIdentity returns the identity of the webhook delivery this request
// belongs to, read from the headers the inbound layer recorded. Sentry marks one
// delivery with a stable delivery/request id: a replay of that delivery repeats
// it, and a new state transition is a new delivery with its own id. The
// documented generic webhook headers carry it as Request-ID; a dedicated
// delivery header (Sentry-Delivery) is used first when an integration or relay
// forwards one.
func deliveryIdentity(headers map[string]string) string {
	for _, name := range []string{"Sentry-Delivery", "Request-ID"} {
		if value, ok := headerValue(headers, name); ok {
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func summaryTitle(eventType string, issue issueDetail) string {
	label := issue.ShortID
	if label == "" {
		label = "issue " + issue.ID
	}
	parts := []string{"[Sentry]"}
	switch eventType {
	case typeRegressed:
		parts = append(parts, "regressed")
	case typeResolved:
		parts = append(parts, "resolved")
	}
	if issue.Level != "" {
		parts = append(parts, issue.Level)
	}
	parts = append(parts, label)
	return strings.Join(parts, " ")
}

func summaryBody(issue issueDetail) string {
	text := firstNonEmpty(issue.Title, issue.Metadata.Title, issue.Metadata.Value, issue.Culprit, issue.ID)
	if issue.Project.Slug != "" {
		text += " in " + issue.Project.Slug
	}
	return text
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func truncateRunes(s string, maxRunes int) string {
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	return string([]rune(s)[:maxRunes])
}

func main() {
	var m manifest
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		fmt.Fprintln(os.Stderr, "sentry plugin: invalid embedded plugin.json:", err)
		os.Exit(1)
	}
	if m.ID == "" || len(m.Apps) == 0 {
		fmt.Fprintln(os.Stderr, "sentry plugin: embedded plugin.json declares no id or apps")
		os.Exit(1)
	}

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 8<<20)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var req jsonrpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}

		resp := jsonrpcResponse{JSONRPC: "2.0", ID: req.ID}

		switch req.Method {
		case "initialize":
			resp.Result = map[string]any{
				"protocol_version": m.ProtocolVersion,
				"plugin_id":        m.ID,
			}

		case "apps":
			var apps []json.RawMessage
			if err := json.Unmarshal(m.Apps, &apps); err != nil {
				resp.Error = map[string]any{"code": -32603, "message": "embedded plugin.json apps are invalid: " + err.Error()}
				break
			}
			resp.Result = apps

		case "recognize":
			var p struct {
				Headers map[string]string `json:"headers"`
				Body    json.RawMessage   `json:"body"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				resp.Error = map[string]any{"code": -32602, "message": "recognize params: " + err.Error()}
				break
			}
			if event, ok := recognizeEvent(p.Headers, p.Body); ok {
				resp.Result = map[string]any{"recognized": true, "event": event}
			} else {
				resp.Result = map[string]any{"recognized": false}
			}

		case "normalize":
			var p struct {
				AppID string        `json:"app_id"`
				Event eventEnvelope `json:"event"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				resp.Error = map[string]any{"code": -32602, "message": "normalize params: " + err.Error()}
				break
			}
			event, err := normalizeEvent(p.Event)
			if err != nil {
				resp.Error = map[string]any{"code": -32603, "message": "normalize: " + err.Error()}
				break
			}
			resp.Result = map[string]any{"event": event}

		case "shutdown":
			resp.Result = map[string]any{"ok": true}
			out, _ := json.Marshal(resp)
			fmt.Println(string(out))
			os.Exit(0)

		default:
			resp.Error = map[string]any{"code": -32601, "message": "method not found"}
		}

		out, _ := json.Marshal(resp)
		fmt.Println(string(out))
	}
}
