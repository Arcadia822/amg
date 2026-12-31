package plugin

import (
	"bytes"
	"context"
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

	"github.com/arcadia/amg/pkg/model"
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
      "description": "Message arrival at a profile-bound named Inbox"
    },
    "channel": {
      "type": "string",
      "description": "Destination address of a named Inbox: inbox.<id>"
    },
    "data": {
      "type": "object",
      "properties": {
        "format": { "type": "string", "enum": ["amg.message.v1"] },
        "inbox_id": {
          "type": "string",
          "description": "Stable named Inbox resource identifier"
        },
        "from": {
          "type": ["string", "null"],
          "description": "Sender session or agent ID"
        },
        "message": {
          "type": "object",
          "properties": {
            "title": { "type": ["string", "null"], "description": "Message title" },
            "content": { "type": "string", "description": "Message text content" },
            "data": { "type": "object", "description": "Structured business KV; keys such as mentions carry no special meaning and numbers keep their exact JSON value" }
          },
          "required": ["content", "data"]
        }
      },
      "required": ["format", "inbox_id", "message"]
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
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
		Schema:        inboxSchema,
		TitleTemplate: "Inbox",
		BodyTemplate:  "{{data.message.content}}",
	})
}

// inboxRecord is one stored Inbox: its public instance record, its receiver
// token and the private profile binding. Version 2 never derives authorization
// from the public OwnerID alone.
type inboxRecord struct {
	Inbox            model.AppResource `json:"inbox"`
	Token            string            `json:"token"`
	CreatedAt        time.Time         `json:"created_at"`
	CreatorSessionID string            `json:"creator_session_id,omitempty"`
	Harness          string            `json:"harness,omitempty"`
	Workspace        string            `json:"workspace,omitempty"`
	Bound            bool              `json:"bound,omitempty"`
}

type inboxFile struct {
	Version   int           `json:"version"`
	Instances []inboxRecord `json:"instances"`
}

const (
	inboxFileVersionV1 = 1
	inboxFileVersionV2 = 2
)

// InboxStore is the app-owned Inbox instance store, persisted under the gateway
// data directory. An empty data directory keeps it in memory, which is what a
// registry built without persistence needs.
type InboxStore struct {
	path string

	mu        sync.Mutex
	instances []inboxRecord
	version   int
}

// newInboxStore loads the store from the data directory, creating the file's
// directory but never the file itself. A version-1 file is loaded as written;
// ResolveBindings later rewrites it to version 2 once Core can resolve the
// creator Session.
func newInboxStore(dataDir string) (*InboxStore, error) {
	store := &InboxStore{version: inboxFileVersionV2}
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
		if file.Version != inboxFileVersionV1 && file.Version != inboxFileVersionV2 && file.Version != 0 {
			return nil, fmt.Errorf("unsupported inbox store version %d", file.Version)
		}
		for i := range file.Instances {
			if file.Instances[i].Inbox.Status == "" {
				file.Instances[i].Inbox.Status = AppResourceStatusActive
			}
			if file.Instances[i].Inbox.CreatedAt.IsZero() {
				file.Instances[i].Inbox.CreatedAt = file.Instances[i].CreatedAt
			}
			if file.Instances[i].CreatorSessionID == "" && file.Version <= inboxFileVersionV1 {
				file.Instances[i].CreatorSessionID = file.Instances[i].Inbox.OwnerID
			}
		}
		store.instances = file.Instances
		if file.Version > 0 {
			store.version = file.Version
		}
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

// InboxSummary is the compact, token-free view returned by amg_inbox_list.
type InboxSummary struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Channel   string    `json:"channel"`
	OwnerID   string    `json:"owner_id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

func inboxOwnedBy(record inboxRecord, sessionID, ownerID string) bool {
	sessionID = strings.TrimSpace(sessionID)
	ownerID = strings.TrimSpace(ownerID)
	if ownerID != "" && record.Inbox.OwnerID == ownerID {
		return true
	}
	if sessionID != "" && (record.Inbox.OwnerID == sessionID || (record.Inbox.OwnerID == "" && record.CreatorSessionID == sessionID)) {
		return true
	}
	return false
}

// ListOwned returns token-free summaries of named Inboxes owned by sessionID or
// ownerID, ordered oldest first. status must be "active" (default) or "all".
func (s *InboxStore) ListOwned(sessionID, ownerID, status string) ([]InboxSummary, error) {
	status = strings.TrimSpace(status)
	if status == "" {
		status = AppResourceStatusActive
	}
	if status != AppResourceStatusActive && status != "all" {
		return nil, fmt.Errorf("status must be %q or %q", AppResourceStatusActive, "all")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	records := sortInboxRecords(s.instances)
	out := make([]InboxSummary, 0)
	for _, record := range records {
		if !inboxOwnedBy(record, sessionID, ownerID) {
			continue
		}
		recStatus := record.Inbox.Status
		if recStatus == "" {
			recStatus = AppResourceStatusActive
		}
		if status == AppResourceStatusActive && recStatus != AppResourceStatusActive {
			continue
		}
		createdAt := record.Inbox.CreatedAt
		if createdAt.IsZero() {
			createdAt = record.CreatedAt
		}
		out = append(out, InboxSummary{
			ID:        record.Inbox.ID,
			Name:      record.Inbox.Name,
			Channel:   record.Inbox.Channel,
			OwnerID:   record.Inbox.OwnerID,
			Status:    recStatus,
			CreatedAt: createdAt.UTC(),
		})
	}
	return out, nil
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

// Binding reports the private profile tuple of one Inbox. bound=false is the
// legacy_unbound state.
func (s *InboxStore) Binding(inboxID string) (inboxRecord, bool) {
	inboxID = strings.TrimSpace(inboxID)
	if inboxID == "" {
		return inboxRecord{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.ID == inboxID {
			return record, true
		}
	}
	return inboxRecord{}, false
}

// BindProfile atomically records the exact owner/Harness/workspace tuple of a
// named Inbox. It refuses to overwrite a different existing binding.
func (s *InboxStore) BindProfile(inboxID string, profile model.SessionProfile) (inboxRecord, bool, error) {
	inboxID = strings.TrimSpace(inboxID)
	if inboxID == "" {
		return inboxRecord{}, false, fmt.Errorf("inbox id is required")
	}
	if !profile.Complete() {
		return inboxRecord{}, false, fmt.Errorf("inbox binding requires owner, harness and workspace")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, record := range s.instances {
		if record.Inbox.ID != inboxID {
			continue
		}
		if record.Bound {
			if record.Harness == profile.Harness && record.Workspace == profile.Workspace && record.Inbox.OwnerID == profile.OwnerID {
				return record, false, nil
			}
			return inboxRecord{}, false, fmt.Errorf("inbox %q is bound to another profile", inboxID)
		}
		bound := record
		bound.Bound = true
		bound.Inbox.OwnerID = profile.OwnerID
		bound.Harness = profile.Harness
		bound.Workspace = profile.Workspace
		if bound.CreatorSessionID == "" {
			bound.CreatorSessionID = record.Inbox.OwnerID
		}
		s.instances[i] = bound
		if err := s.saveLocked(); err != nil {
			s.instances[i] = record
			return inboxRecord{}, false, err
		}
		return bound, true, nil
	}
	return inboxRecord{}, false, fmt.Errorf("inbox %q not found", inboxID)
}

// ResolveBindings upgrades a version-1 file to version 2. A resolvable creator
// Session supplies the private tuple and the public OwnerID is rewritten to the
// stable owner; an incomplete fact set stays legacy_unbound with its old id,
// token, close state, history and subscriptions untouched.
func (s *InboxStore) ResolveBindings(resolve func(context.Context, string) (model.SessionProfile, bool, error), ctx context.Context, bind func(context.Context, string, model.SessionProfile) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.version >= inboxFileVersionV2 {
		return nil
	}
	upgraded := make([]inboxRecord, len(s.instances))
	copy(upgraded, s.instances)
	for i := range upgraded {
		record := upgraded[i]
		if record.CreatorSessionID == "" {
			record.CreatorSessionID = record.Inbox.OwnerID
		}
		if resolve != nil && record.CreatorSessionID != "" {
			profile, ok, err := resolve(ctx, record.CreatorSessionID)
			if err != nil {
				return err
			}
			if ok && profile.Complete() {
				record.Bound = true
				record.Inbox.OwnerID = profile.OwnerID
				record.Harness = profile.Harness
				record.Workspace = profile.Workspace
				if bind != nil {
					if err := bind(ctx, record.Inbox.ID, profile); err != nil {
						return err
					}
				}
			}
		}
		upgraded[i] = record
	}
	previous, previousVersion := s.instances, s.version
	s.instances = upgraded
	s.version = inboxFileVersionV2
	if err := s.saveLocked(); err != nil {
		s.instances, s.version = previous, previousVersion
		return err
	}
	return nil
}

// CreateInbox issues a new named Inbox with a generated inb_<hex> id and its
// receiver token. The name is a display label and is deliberately not globally unique.
func (s *InboxStore) CreateInbox(name string, profile model.SessionProfile, creatorSessionID string) (model.AppResource, string, error) {
	return s.CreateInboxWithID("", name, profile, creatorSessionID)
}

// CreateInboxWithID issues a new named Inbox using caller-supplied readable slug
// id when non-empty (rejecting reserved prefixes and duplicate IDs with
// model.ErrConflict), or generates an inb_<hex> id when id is empty.
func (s *InboxStore) CreateInboxWithID(id, name string, profile model.SessionProfile, creatorSessionID string) (model.AppResource, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return model.AppResource{}, "", fmt.Errorf("inbox name is required")
	}
	if id != "" {
		validatedID, err := model.ValidateSlug(id)
		if err != nil {
			return model.AppResource{}, "", fmt.Errorf("invalid inbox %w", err)
		}
		id = validatedID
	} else {
		var err error
		id, err = generateInboxID()
		if err != nil {
			return model.AppResource{}, "", err
		}
	}
	token, err := generateInboxToken()
	if err != nil {
		return model.AppResource{}, "", err
	}

	now := time.Now().UTC()
	ownerID := strings.TrimSpace(creatorSessionID)
	if profile.Complete() {
		ownerID = profile.OwnerID
	}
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
	for _, existing := range s.instances {
		if existing.Inbox.ID == id {
			return model.AppResource{}, "", fmt.Errorf("%w: inbox %q already exists", model.ErrConflict, id)
		}
	}
	record := inboxRecord{
		Inbox:            instance,
		Token:            token,
		CreatedAt:        now,
		CreatorSessionID: creatorSessionID,
		Harness:          profile.Harness,
		Workspace:        profile.Workspace,
		Bound:            profile.Complete(),
	}
	s.instances = append(s.instances, record)
	if err := s.saveLocked(); err != nil {
		s.instances = s.instances[:len(s.instances)-1]
		return model.AppResource{}, "", err
	}
	return instance, token, nil
}

// ResolveInbox resolves an Inbox by exact id (or inbox.<id>) first, then by
// exact unique display name among owned/visible Inboxes (all Inboxes when both
// sessionID and ownerID are empty). Multiple matching names return *model.AmbiguousError.
func (s *InboxStore) ResolveInbox(idOrName, sessionID, ownerID string) (model.AppResource, error) {
	query := strings.TrimSpace(idOrName)
	if query == "" {
		return model.AppResource{}, fmt.Errorf("inbox identifier is required")
	}
	exactID := strings.TrimPrefix(query, InboxChannelPrefix)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, record := range s.instances {
		if record.Inbox.ID == query || record.Inbox.ID == exactID {
			return record.Inbox, nil
		}
	}
	filterOwned := strings.TrimSpace(sessionID) != "" || strings.TrimSpace(ownerID) != ""
	var matched []model.AppResource
	for _, record := range s.instances {
		if filterOwned && !inboxOwnedBy(record, sessionID, ownerID) {
			continue
		}
		if record.Inbox.Name == query {
			matched = append(matched, record.Inbox)
		}
	}
	switch len(matched) {
	case 0:
		return model.AppResource{}, fmt.Errorf("inbox %q not found", query)
	case 1:
		return matched[0], nil
	default:
		candidates := make([]string, len(matched))
		for i, res := range matched {
			candidates[i] = res.ID
		}
		sort.Strings(candidates)
		return model.AppResource{}, &model.AmbiguousError{Query: query, Kind: "inbox", Candidates: candidates}
	}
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
	data, err := json.MarshalIndent(inboxFile{Version: inboxFileVersionV2, Instances: s.instances}, "", "  ")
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
			"format":   "amg.message.v1",
			"inbox_id": inboxID,
			"message": map[string]any{
				"title":   "<optional title>",
				"content": "<message payload or text>",
				"data":    map[string]any{},
			},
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
	var rawObj map[string]json.RawMessage
	if len(ev.Data) > 0 {
		if err := json.Unmarshal(ev.Data, &rawObj); err != nil || rawObj == nil {
			return ev, fmt.Errorf("inbox data must be a JSON object: %w", err)
		}
	} else {
		return ev, fmt.Errorf("inbox data must be a JSON object")
	}

	var rawFmt string
	rawFmtBytes, ok := rawObj["format"]
	if !ok || json.Unmarshal(rawFmtBytes, &rawFmt) != nil || rawFmt != "amg.message.v1" {
		return ev, fmt.Errorf("inbox data must follow amg.message.v1 protocol: data.format=\"amg.message.v1\", data.inbox_id, and data.message {title, content, data}")
	}
	// External publication cannot provide system 'from' (case-insensitive check)
	if !ev.Source.Verified {
		for k := range rawObj {
			if strings.EqualFold(k, "from") {
				return ev, fmt.Errorf("system from cannot be provided in external inbox publication: must be omitted")
			}
		}
	}

	// Reject case-variant alias keys that would bypass raw validation via Go's case-insensitive unmarshaling
	for k := range rawObj {
		switch {
		case strings.EqualFold(k, "format") && k != "format":
			return ev, fmt.Errorf("unknown field %q in inbox data: must be lowercase \"format\"", k)
		case strings.EqualFold(k, "inbox_id") && k != "inbox_id":
			return ev, fmt.Errorf("unknown field %q in inbox data: must be lowercase \"inbox_id\"", k)
		case strings.EqualFold(k, "message") && k != "message":
			return ev, fmt.Errorf("unknown field %q in inbox data: must be lowercase \"message\"", k)
		case strings.EqualFold(k, "dedup_key") && k != "dedup_key":
			return ev, fmt.Errorf("unknown field %q in inbox data: must be lowercase \"dedup_key\"", k)
		case strings.EqualFold(k, "from") && k != "from":
			return ev, fmt.Errorf("unknown field %q in inbox data: must be lowercase \"from\"", k)
		}
	}

	var rawMsg map[string]json.RawMessage
	rawMsgBytes, ok := rawObj["message"]
	if !ok || len(rawMsgBytes) == 0 {
		return ev, fmt.Errorf("inbox data must include message object")
	}
	if err := json.Unmarshal(rawMsgBytes, &rawMsg); err != nil || rawMsg == nil {
		return ev, fmt.Errorf("inbox data.message must be a JSON object")
	}

	for k := range rawMsg {
		switch {
		case strings.EqualFold(k, "content") && k != "content":
			return ev, fmt.Errorf("unknown field %q in inbox data.message: must be lowercase \"content\"", k)
		case strings.EqualFold(k, "title") && k != "title":
			return ev, fmt.Errorf("unknown field %q in inbox data.message: must be lowercase \"title\"", k)
		case strings.EqualFold(k, "data") && k != "data":
			return ev, fmt.Errorf("unknown field %q in inbox data.message: must be lowercase \"data\"", k)
		}
	}
	rawContent, ok := rawMsg["content"]
	if !ok {
		return ev, fmt.Errorf("inbox data.message.content is required")
	}
	if bytes.Equal(bytes.TrimSpace(rawContent), []byte("null")) {
		return ev, fmt.Errorf("inbox data.message.content must be a string")
	}
	var contentStr string
	if err := json.Unmarshal(rawContent, &contentStr); err != nil {
		return ev, fmt.Errorf("inbox data.message.content must be a string: %w", err)
	}

	if rawTitle, ok := rawMsg["title"]; ok && !bytes.Equal(bytes.TrimSpace(rawTitle), []byte("null")) {
		var titleStr string
		if err := json.Unmarshal(rawTitle, &titleStr); err != nil {
			return ev, fmt.Errorf("inbox data.message.title must be a string: %w", err)
		}
	}

	rawData, ok := rawMsg["data"]
	if !ok || strings.TrimSpace(string(rawData)) == "" {
		return ev, fmt.Errorf("inbox data.message.data is required")
	}
	if _, err := ParseMessageContent("", "", rawData); err != nil {
		return ev, fmt.Errorf("inbox data.message.data must be a JSON object: %w", err)
	}

	var env struct {
		Format   string          `json:"format"`
		InboxID  string          `json:"inbox_id"`
		From     string          `json:"from"`
		Message  *MessageContent `json:"message"`
		DedupKey string          `json:"dedup_key"`
	}
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		return ev, fmt.Errorf("inbox data must be a JSON object: %w", err)
	}
	if env.Message == nil {
		return ev, fmt.Errorf("inbox data must include non-null message object")
	}
	if env.Message.Content == "" && contentStr != "" {
		env.Message.Content = contentStr
	}
	inboxID := env.InboxID
	if inboxID == "" {
		return ev, fmt.Errorf("inbox data.inbox_id is required")
	}
	if inboxID != strings.TrimSpace(inboxID) {
		return ev, fmt.Errorf("inbox data.inbox_id %q is not a canonical inbox id", inboxID)
	}

	// Only a named Inbox instance is a routable destination. The implicit
	// session.<id>/agent.<owner> addresses were retired by the Inbox cutover.
	if model.IsDefaultAddress(inboxID) {
		return ev, fmt.Errorf("default Inbox address %q was retired; publish to a named inbox.<id>", inboxID)
	}
	instance, ok := store.ResourceByID(inboxID)
	if !ok {
		return ev, fmt.Errorf("unknown inbox %q", inboxID)
	}
	if instance.Status == AppResourceStatusClosed {
		return ev, fmt.Errorf("inbox %q is closed", inboxID)
	}
	channel := instance.Channel
	displayName := instance.Name

	if ev.Type == "" {
		ev.Type = InboxEventType
	}
	if ev.Type != InboxEventType {
		return ev, fmt.Errorf("inbox event type must be %q, got %q", InboxEventType, ev.Type)
	}

	if ev.Channel != "" && ev.Channel != channel {
		return ev, fmt.Errorf("inbox channel %q does not match inbox_id %q (%s)", ev.Channel, inboxID, channel)
	}
	ev.Channel = channel

	// A retry reuses the sender's own key; the stored key is always scoped to this
	// address, so two Inboxes never share one dedup identity.
	prefix := inboxID + ":"
	if ev.DedupKey != "" {
		if !strings.HasPrefix(ev.DedupKey, prefix) {
			ev.DedupKey = prefix + ev.DedupKey
		}
	} else if key := strings.TrimSpace(env.DedupKey); key != "" {
		ev.DedupKey = prefix + strings.TrimPrefix(key, prefix)
	}

	ev.AppID = InboxAppID
	title := env.Message.Title
	if title == "" {
		title = displayName
	}
	if ev.Summary.Title == "" && ev.Summary.Body == "" {
		ev.Summary = LimitSummary(title, contentStr)
	} else if ev.Summary.Title == "" {
		ev.Summary.Title = TruncateRunes(title, MaxTitleRunes)
		ev.Summary.Truncated = ev.Summary.Truncated || ev.Summary.Title != title
	} else if ev.Summary.Body == "" {
		ev.Summary.Body = TruncateRunes(contentStr, MaxBodyRunes)
		ev.Summary.Truncated = ev.Summary.Truncated || ev.Summary.Body != contentStr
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
	if strings.HasPrefix(target, InboxChannelPrefix) {
		target = strings.TrimPrefix(target, InboxChannelPrefix)
	}
	if target == "" {
		return model.Event{}, fmt.Errorf("inbox target is required")
	}

	// Only a named Inbox instance is a routable destination. The implicit
	// session.<id>/agent.<owner> addresses were retired by the Inbox cutover and
	// are refused by normalization, so composition never accepts one.
	instance, ok := store.ResourceByID(target)
	if !ok {
		return model.Event{}, fmt.Errorf("unknown inbox %q", target)
	}
	if instance.Status == AppResourceStatusClosed {
		return model.Event{}, fmt.Errorf("inbox %q is closed", target)
	}
	channel := instance.Channel

	msgContent, err := ParseMessageContent(req.Title, req.Content, req.Data)
	if err != nil {
		return model.Event{}, err
	}

	env := InboxMessageEnvelope{
		Format:  "amg.message.v1",
		InboxID: target,
		From:    sender,
		Message: msgContent,
	}

	data, err := json.Marshal(env)
	if err != nil {
		return model.Event{}, fmt.Errorf("compose inbox data: %w", err)
	}

	ev := model.Event{
		AppID:      InboxAppID,
		Type:       InboxEventType,
		Channel:    channel,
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
