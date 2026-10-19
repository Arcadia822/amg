package plugin

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// InboxAppID is the builtin App that owns named Inbox instances. The App owns its
// instances, their stable addresses and their tokens; nothing about an Inbox is a
// core subscriber, subscription or binding record.
const InboxAppID = "inbox"

// InboxChannelPrefix makes an Inbox address recognizable in one channel token: a
// subscription filter names the whole address, and nothing else produces it.
const InboxChannelPrefix = "inbox."

// InboxEventType is the normalized type of a published Inbox message.
const InboxEventType = "inbox.message"

// inboxDeliveryPath is the existing generic ingest route an independent program
// posts to. Inbox adds no delivery route of its own.
const inboxDeliveryPath = "/api/v1/events"

const (
	AppResourceStatusActive = "active"
	AppResourceStatusClosed = "closed"
)

var inboxSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "InboxEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": ["inbox.message"],
      "description": "Named Inbox message arrival"
    },
    "channel": {
      "type": "string",
      "description": "Stable Inbox address, as reported by discovery"
    },
    "data": {
      "type": "object",
      "properties": {
        "inbox_id": {
          "type": "string",
          "description": "Stable Inbox identifier"
        }
      },
      "required": ["inbox_id"]
    }
  },
  "required": ["type", "channel", "data"]
}`)

// BuildInboxApp constructs and compiles the Inbox app.
func BuildInboxApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:              InboxAppID,
		Name:            "Inbox",
		Icon:            "inbox.png",
		PluginID:        "builtin",
		Enabled:         true,
		Protected:       true,
		RetainedHistory: true,
		Schema:          inboxSchema,
		TitleTemplate:   "Inbox",
		BodyTemplate:    "{{data.content}}",
	})
}

// inboxRecord is one stored Inbox: its public instance record and its receiver
// token. The token is stored because the protected management surface must be able
// to reveal it to the operating human; the file is written 0600.
type inboxRecord struct {
	Inbox     model.AppResource `json:"inbox"`
	Token     string            `json:"token"`
	CreatedAt time.Time         `json:"created_at"`
}

type inboxFile struct {
	Version   int           `json:"version"`
	Instances []inboxRecord `json:"instances"`
}

// InboxStore is the app-owned Inbox instance store, persisted under the gateway
// data directory. An empty data directory keeps it in memory, which is what a
// registry built without persistence needs.
type InboxStore struct {
	path string

	mu        sync.Mutex
	instances []inboxRecord
}

// newInboxStore loads the store from the data directory, creating the file's
// directory but never the file itself.
func newInboxStore(dataDir string) (*InboxStore, error) {
	store := &InboxStore{}
	if dataDir == "" {
		return store, nil
	}
	dir := filepath.Join(dataDir, "apps")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create inbox store dir: %w", err)
	}
	store.path = filepath.Join(dir, "inbox.json")

	raw, err := os.ReadFile(store.path)
	switch {
	case err == nil:
		var file inboxFile
		if err := json.Unmarshal(raw, &file); err != nil {
			return nil, fmt.Errorf("parse inbox store: %w", err)
		}
		for i := range file.Instances {
			if file.Instances[i].Inbox.Status == "" {
				file.Instances[i].Inbox.Status = AppResourceStatusActive
			}
			if file.Instances[i].Inbox.CreatedAt.IsZero() {
				file.Instances[i].Inbox.CreatedAt = file.Instances[i].CreatedAt
			}
		}
		store.instances = file.Instances
		_ = os.Chmod(store.path, 0o600)
	case os.IsNotExist(err):
	default:
		return nil, fmt.Errorf("read inbox store: %w", err)
	}
	return store, nil
}

// Resources returns the public instance records, oldest first.
func (s *InboxStore) Resources() []model.AppResource {
	s.mu.Lock()
	defer s.mu.Unlock()

	records := sortInboxRecords(s.instances)
	out := make([]model.AppResource, 0, len(records))
	for _, record := range records {
		out = append(out, record.Inbox)
	}
	return out
}

// ResourceByID resolves one instance by its stable identifier.
func (s *InboxStore) ResourceByID(id string) (model.AppResource, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.AppResource{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.ID == id {
			return record.Inbox, true
		}
	}
	return model.AppResource{}, false
}

// ResourceByChannel resolves the instance a stable address belongs to.
func (s *InboxStore) ResourceByChannel(channel string) (model.AppResource, bool) {
	channel = strings.TrimSpace(channel)
	if channel == "" {
		return model.AppResource{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.Channel == channel {
			return record.Inbox, true
		}
	}
	return model.AppResource{}, false
}

// AuthorizeInboxToken reports whether a presented token is that instance's receiver
// token. The comparison is constant time and never reveals which part failed.
func (s *InboxStore) AuthorizeInboxToken(inboxID, token string) bool {
	inboxID = strings.TrimSpace(inboxID)
	token = strings.TrimSpace(token)
	if inboxID == "" || token == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.ID != inboxID {
			continue
		}
		return subtle.ConstantTimeCompare([]byte(record.Token), []byte(token)) == 1
	}
	return false
}

// ResourceByToken resolves the one Inbox a receiver token belongs to, so a read
// authorized by that token can only ever see that Inbox's messages.
func (s *InboxStore) ResourceByToken(token string) (model.AppResource, bool) {
	token = strings.TrimSpace(token)
	if token == "" {
		return model.AppResource{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if subtle.ConstantTimeCompare([]byte(record.Token), []byte(token)) == 1 {
			return record.Inbox, true
		}
	}
	return model.AppResource{}, false
}

// CreateInbox issues a new named Inbox and its receiver token. The name is a
// display label and is deliberately not globally unique.
func (s *InboxStore) CreateInbox(name, ownerID string) (model.AppResource, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return model.AppResource{}, "", fmt.Errorf("inbox name is required")
	}
	id, err := generateInboxID()
	if err != nil {
		return model.AppResource{}, "", err
	}
	token, err := generateInboxToken()
	if err != nil {
		return model.AppResource{}, "", err
	}

	now := time.Now().UTC()
	instance := model.AppResource{
		ID:        id,
		Name:      TruncateRunes(name, MaxTitleRunes),
		Channel:   InboxChannelPrefix + id,
		OwnerID:   ownerID,
		Delivery:  inboxDelivery(id),
		Status:    AppResourceStatusActive,
		CreatedAt: now,
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	record := inboxRecord{Inbox: instance, Token: token, CreatedAt: now}
	s.instances = append(s.instances, record)
	if err := s.saveLocked(); err != nil {
		s.instances = s.instances[:len(s.instances)-1]
		return model.AppResource{}, "", err
	}
	return instance, token, nil
}

// InboxCredential reveals one instance's receiver token. It is only reachable
// through the protected management surface; no ordinary tool exposes it.
func (s *InboxStore) InboxCredential(inboxID string) (string, error) {
	inboxID = strings.TrimSpace(inboxID)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.ID == inboxID {
			return record.Token, nil
		}
	}
	return "", fmt.Errorf("inbox %q not found", inboxID)
}

// CloseInbox closes an inbox instance. Closed inboxes reject new publish and subscribe operations.
func (s *InboxStore) CloseInbox(inboxID string) (model.AppResource, error) {
	inboxID = strings.TrimSpace(inboxID)
	if inboxID == "" {
		return model.AppResource{}, fmt.Errorf("inbox id is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, record := range s.instances {
		if record.Inbox.ID != inboxID {
			continue
		}
		if record.Inbox.Status == AppResourceStatusClosed {
			return record.Inbox, nil
		}
		// The candidate state is persisted before it is committed in memory: a
		// failed write must never leave a retry reporting success for a closure
		// that the file on disk never recorded.
		closed := record
		closed.Inbox.Status = AppResourceStatusClosed
		s.instances[i] = closed
		if err := s.saveLocked(); err != nil {
			s.instances[i] = record
			return model.AppResource{}, err
		}
		return closed.Inbox, nil
	}
	return model.AppResource{}, fmt.Errorf("inbox %q not found", inboxID)
}

// saveLocked writes the store atomically. The caller holds the lock.
func (s *InboxStore) saveLocked() error {
	if s.path == "" {
		return nil
	}
	data, err := json.MarshalIndent(inboxFile{Version: 1, Instances: s.instances}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal inbox store: %w", err)
	}
	temp := s.path + ".tmp"
	if err := os.WriteFile(temp, data, 0o600); err != nil {
		return fmt.Errorf("write inbox store: %w", err)
	}
	if err := os.Rename(temp, s.path); err != nil {
		return fmt.Errorf("replace inbox store: %w", err)
	}
	_ = os.Chmod(s.path, 0o600)
	return nil
}

// inboxDelivery documents the exact publish recipe of one Inbox so a discovery read
// already answers "what do I post, and where".
func inboxDelivery(inboxID string) model.ResourceDelivery {
	body, err := json.Marshal(map[string]any{
		"app_id":    InboxAppID,
		"type":      InboxEventType,
		"dedup_key": "<sender-stable id: a retry reuses it>",
		"data": map[string]any{
			"inbox_id": inboxID,
			"content":  "<message payload or text>",
			"from":     "<optional sender label>",
		},
	})
	if err != nil {
		body = nil
	}
	return model.ResourceDelivery{
		Method:      "POST",
		Path:        inboxDeliveryPath,
		ContentType: "application/json",
		Body:        body,
	}
}

func generateInboxID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate inbox id: %w", err)
	}
	return "inb_" + hex.EncodeToString(b), nil
}

func generateInboxToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate inbox token: %w", err)
	}
	return "inbt_" + hex.EncodeToString(b), nil
}

// NormalizeInboxEvent turns a published Inbox envelope into the normalized event the
// gateway indexes: the stable address becomes the channel and the dedup key is
// scoped to the Inbox. The published body is preserved verbatim as the event data:
// nothing merges or hides the original.
func NormalizeInboxEvent(store *InboxStore, ev model.Event) (model.Event, error) {
	if store == nil {
		return ev, fmt.Errorf("inbox app is unavailable")
	}
	var probe struct {
		InboxID  string          `json:"inbox_id"`
		DedupKey string          `json:"dedup_key"`
		Content  json.RawMessage `json:"content"`
	}
	if len(ev.Data) > 0 {
		if err := json.Unmarshal(ev.Data, &probe); err != nil {
			return ev, fmt.Errorf("inbox data must be a JSON object: %w", err)
		}
	}
	// The stored payload is preserved byte for byte, so the identifier it carries is
	// the one every later filter is matched against: a padded value would authorize
	// the canonical channel and then never match a canonical event. It is refused
	// here instead of being silently rewritten into the business data.
	inboxID := probe.InboxID
	if inboxID == "" {
		return ev, fmt.Errorf("inbox data.inbox_id is required")
	}
	if inboxID != strings.TrimSpace(inboxID) {
		return ev, fmt.Errorf("inbox data.inbox_id %q is not a canonical inbox id", inboxID)
	}

	instance, ok := store.ResourceByID(inboxID)
	if !ok {
		return ev, fmt.Errorf("unknown inbox %q", inboxID)
	}
	if instance.Status == AppResourceStatusClosed {
		return ev, fmt.Errorf("inbox %q is closed", inboxID)
	}

	if ev.Type == "" {
		ev.Type = InboxEventType
	}
	if ev.Type != InboxEventType {
		return ev, fmt.Errorf("inbox event type must be %q, got %q", InboxEventType, ev.Type)
	}

	if ev.Channel != "" && ev.Channel != instance.Channel {
		return ev, fmt.Errorf("inbox channel %q does not match inbox_id %q (%s)", ev.Channel, inboxID, instance.Channel)
	}
	ev.Channel = instance.Channel

	// A retry reuses the sender's own key; the stored key is always scoped to this
	// instance, so two Inboxes never share one dedup identity.
	prefix := instance.ID + ":"
	if ev.DedupKey != "" {
		if !strings.HasPrefix(ev.DedupKey, prefix) {
			ev.DedupKey = prefix + ev.DedupKey
		}
	} else if key := strings.TrimSpace(probe.DedupKey); key != "" {
		ev.DedupKey = prefix + strings.TrimPrefix(key, prefix)
	}

	// The summary body is display text only; it never replaces the stored payload.
	// Decoding it from raw JSON keeps large integers and nested values intact
	// instead of re-encoding them through float64.
	var summaryBody string
	if len(probe.Content) > 0 {
		var text string
		if err := json.Unmarshal(probe.Content, &text); err == nil {
			summaryBody = text
		} else {
			summaryBody = string(probe.Content)
		}
	}
	if summaryBody == "" {
		summaryBody = ev.Summary.Body
	}

	ev.AppID = InboxAppID
	if ev.Summary.Title == "" {
		ev.Summary.Title = TruncateRunes(instance.Name, MaxTitleRunes)
	}
	if ev.Summary.Body == "" {
		ev.Summary.Body = TruncateRunes(summaryBody, MaxBodyRunes)
	}
	if ev.Source.Platform == "" {
		ev.Source.Platform = InboxAppID
	}
	ev.Source.Headers = stripInboxSourceCredentials(ev.Source.Headers)
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if ev.ReceivedAt.IsZero() {
		ev.ReceivedAt = time.Now().UTC()
	}
	return ev, nil
}

// inboxIDConditionValue resolves the value of one data.inbox_id eq condition. The
// gateway matches a stored filter against the published payload verbatim, so a value
// that only resolves after trimming (for example " inb_1 ") would authorize the
// canonical channel and then never match a canonical event. Such a value is rejected
// rather than normalized: the condition keeps the caller's own bytes, and the App
// preserves the published payload verbatim, so only the canonical identifier can be
// honored by both sides.
func inboxIDConditionValue(cond model.Condition) (string, bool, error) {
	if cond.Path != "data.inbox_id" || cond.Op != "eq" {
		return "", false, nil
	}
	var id string
	if err := json.Unmarshal(cond.Value, &id); err != nil || id == "" {
		return "", false, nil
	}
	if id != strings.TrimSpace(id) {
		return "", true, fmt.Errorf("data.inbox_id %q is not a canonical inbox id: %w", id, model.ErrForbidden)
	}
	return id, true, nil
}

// ComposeInboxMessage constructs and normalizes an event for the Inbox App from a SendRequest.
func ComposeInboxMessage(store *InboxStore, sender string, req model.SendRequest) (model.Event, error) {
	if store == nil {
		return model.Event{}, fmt.Errorf("inbox app is unavailable")
	}
	target := strings.TrimSpace(req.Target)
	if target == "" {
		target = strings.TrimSpace(req.Channel)
	}
	if strings.HasPrefix(target, InboxChannelPrefix) {
		target = strings.TrimPrefix(target, InboxChannelPrefix)
	}
	if target == "" {
		return model.Event{}, fmt.Errorf("inbox target or channel is required")
	}

	instance, ok := store.ResourceByID(target)
	if !ok {
		return model.Event{}, fmt.Errorf("unknown inbox %q", target)
	}
	if instance.Status == AppResourceStatusClosed {
		return model.Event{}, fmt.Errorf("inbox %q is closed", target)
	}

	var data json.RawMessage
	if len(req.Data) > 0 {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(req.Data, &obj); err != nil || obj == nil {
			return model.Event{}, fmt.Errorf("inbox data must be a JSON object")
		}
		// Only envelope-owned fields are rewritten; every business value keeps its
		// exact original bytes, so an identifier beyond float64 precision survives.
		obj["inbox_id"] = jsonQuote(instance.ID)
		if _, ok := obj["content"]; !ok && req.Content != "" {
			obj["content"] = jsonQuote(req.Content)
		}
		if _, ok := obj["from"]; !ok && sender != "" {
			obj["from"] = jsonQuote(sender)
		}
		raw, err := json.Marshal(obj)
		if err != nil {
			return model.Event{}, fmt.Errorf("compose inbox data: %w", err)
		}
		data = raw
	} else {
		payload := map[string]any{
			"inbox_id": instance.ID,
			"content":  req.Content,
		}
		if sender != "" {
			payload["from"] = sender
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return model.Event{}, fmt.Errorf("compose inbox data: %w", err)
		}
		data = raw
	}

	ev := model.Event{
		AppID:      InboxAppID,
		Type:       InboxEventType,
		Channel:    instance.Channel,
		DedupKey:   req.DedupKey,
		Data:       data,
		OccurredAt: time.Now().UTC(),
		ReceivedAt: time.Now().UTC(),
		Source: model.Source{
			Platform: InboxAppID,
			Verified: true,
		},
	}
	return NormalizeInboxEvent(store, ev)
}

// jsonQuote renders s as a JSON string literal. A Go string literal is not
// necessarily valid JSON, and nothing here may fall back to an unquoted form.
func jsonQuote(s string) json.RawMessage {
	raw, err := json.Marshal(s)
	if err != nil {
		return json.RawMessage(`""`)
	}
	return raw
}

// inboxCredentialHeaders are the header names that carry a credential or a live
// session. They are metadata, never business payload, so an Inbox event must not
// persist them: the stored event is readable through the ordinary detail path.
// The shared ingest boundary sanitizes captured transport headers too; this is the
// App's own defense for a body that arrives with a pre-populated source object.
var inboxCredentialHeaders = map[string]bool{
	"authorization":        true,
	"proxy-authorization":  true,
	"cookie":               true,
	"set-cookie":           true,
	"x-api-key":            true,
	"x-auth-token":         true,
	"x-amz-security-token": true,
	"x-session-id":         true,
}

// stripInboxSourceCredentials removes credential-bearing names from an event's
// source headers, preserving every other opaque entry verbatim.
func stripInboxSourceCredentials(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return headers
	}
	out := make(map[string]string, len(headers))
	for name, value := range headers {
		if inboxCredentialHeaders[strings.ToLower(strings.TrimSpace(name))] {
			continue
		}
		out[name] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sortInboxRecords(records []inboxRecord) []inboxRecord {
	sorted := append([]inboxRecord(nil), records...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].CreatedAt.Before(sorted[j].CreatedAt) })
	return sorted
}
