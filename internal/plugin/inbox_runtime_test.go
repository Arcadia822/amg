package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func TestInboxAppRegistrationAndSchema(t *testing.T) {
	reg := newRegistry(t)

	compiled, ok := reg.Compiled(InboxAppID)
	if !ok {
		t.Fatalf("missing compiled inbox app")
	}

	if !compiled.App.Protected {
		t.Errorf("inbox app must be protected")
	}
	if !compiled.App.RetainedHistory {
		t.Errorf("inbox app must have retained_history=true")
	}

	// Subscribable fields must include data.inbox_id, channel, and type.
	for _, expectedPath := range []string{"data.inbox_id", "channel", "type"} {
		if _, ok := compiled.Fields[expectedPath]; !ok {
			t.Errorf("inbox app missing field validator for %q", expectedPath)
		}
	}

	// Validate data.inbox_id eq condition
	if err := reg.Validate(InboxAppID, []model.Condition{
		{Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`"inb_123456"`)},
	}); err != nil {
		t.Errorf("expected data.inbox_id eq to validate, got: %v", err)
	}

	// Validate type eq inbox.message
	if err := reg.Validate(InboxAppID, []model.Condition{
		{Path: "type", Op: "eq", Value: json.RawMessage(`"inbox.message"`)},
	}); err != nil {
		t.Errorf("expected type eq inbox.message to validate, got: %v", err)
	}

	// Strict enum enforcement: type eq other
	if err := reg.Validate(InboxAppID, []model.Condition{
		{Path: "type", Op: "eq", Value: json.RawMessage(`"other.type"`)},
	}); err == nil {
		t.Errorf("expected invalid event type to be rejected by schema enum")
	}

	// Type mismatch: number instead of string
	if err := reg.Validate(InboxAppID, []model.Condition{
		{Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`12345`)},
	}); err == nil {
		t.Errorf("expected number value for data.inbox_id to be rejected by schema")
	}

	// Unknown field path rejected
	if err := reg.Validate(InboxAppID, []model.Condition{
		{Path: "data.unknown_field", Op: "eq", Value: json.RawMessage(`"val"`)},
	}); err == nil {
		t.Errorf("expected undeclared field path to be rejected")
	}
}

func TestInboxStorePersistenceAndPermissions(t *testing.T) {
	dir := t.TempDir()
	store, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}

	inst, token, err := store.CreateInbox("Engineering Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_user1")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	if inst.ID == "" || !strings.HasPrefix(inst.ID, "inb_") {
		t.Errorf("unexpected inbox id: %q", inst.ID)
	}
	if inst.Status != AppResourceStatusActive {
		t.Errorf("expected active status, got: %q", inst.Status)
	}
	if inst.CreatedAt.IsZero() {
		t.Errorf("expected non-zero created_at")
	}
	if token == "" || !strings.HasPrefix(token, "inbt_") {
		t.Errorf("unexpected token format: %q", token)
	}

	filePath := filepath.Join(dir, "apps", "inbox.json")
	info, err := os.Stat(filePath)
	if err != nil {
		t.Fatalf("stat inbox store file: %v", err)
	}
	perm := info.Mode().Perm()
	if perm != 0o600 {
		t.Errorf("expected inbox store file mode 0600, got %#o", perm)
	}

	// Re-load store from same dir
	store2, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("reopen inbox store: %v", err)
	}
	resources := store2.Resources()
	if len(resources) != 1 {
		t.Fatalf("expected 1 resource in reopened store, got %d", len(resources))
	}
	if resources[0].ID != inst.ID || resources[0].Name != "Engineering Inbox" {
		t.Errorf("reopened resource mismatch: %+v", resources[0])
	}
	if resources[0].Status != AppResourceStatusActive {
		t.Errorf("expected reopened status active, got %q", resources[0].Status)
	}

	if !store2.AuthorizeInboxToken(inst.ID, token) {
		t.Errorf("AuthorizeInboxToken failed on reopened store")
	}
	if store2.AuthorizeInboxToken(inst.ID, "wrong_token") {
		t.Errorf("AuthorizeInboxToken succeeded for wrong token")
	}
}

// TestCloseInboxRollsBackOnPersistenceFailure pins the boundary that a closure the
// disk never recorded is not reported as done: a retry must close for real rather
// than skip the write because memory already says "closed".
func TestCloseInboxRollsBackOnPersistenceFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission enforcement cannot be exercised as root")
	}
	dir := t.TempDir()
	store, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}
	inst, _, err := store.CreateInbox("Rollback Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_rollback")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	// Make the store directory unwritable so the atomic replace fails.
	appsDir := filepath.Join(dir, "apps")
	if err := os.Chmod(appsDir, 0o500); err != nil {
		t.Fatalf("chmod apps dir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(appsDir, 0o700) })

	if _, err := store.CloseInbox(inst.ID); err == nil {
		t.Fatalf("expected the failed close to report an error")
	}

	stored, ok := store.ResourceByID(inst.ID)
	if !ok {
		t.Fatalf("inbox disappeared after a failed close")
	}
	if stored.Status != AppResourceStatusActive {
		t.Errorf("failed close must be rolled back, status is %q", stored.Status)
	}

	// Storage recovers: the retry must actually persist the closure.
	if err := os.Chmod(appsDir, 0o700); err != nil {
		t.Fatalf("restore apps dir: %v", err)
	}
	closed, err := store.CloseInbox(inst.ID)
	if err != nil {
		t.Fatalf("retry close: %v", err)
	}
	if closed.Status != AppResourceStatusClosed {
		t.Errorf("expected closed status after retry, got %q", closed.Status)
	}

	reopened, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("reopen inbox store: %v", err)
	}
	persisted, ok := reopened.ResourceByID(inst.ID)
	if !ok {
		t.Fatalf("inbox missing from reopened store")
	}
	if persisted.Status != AppResourceStatusClosed {
		t.Errorf("closure was not persisted: reopened status %q", persisted.Status)
	}
}

func TestInboxAuthorizeApp(t *testing.T) {
	dir := t.TempDir()
	reg, err := New(context.Background(), Options{DataDir: dir})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	defer reg.Close()

	inst, token, err := reg.Inbox().CreateInbox("Team Alerts", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_creator")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	filters := []model.Condition{
		{Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`"` + inst.ID + `"`)},
	}

	// Subscribe without token -> ErrUnauthorized
	ctxNoToken := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_sub1"})
	_, err = reg.AuthorizeApp(ctxNoToken, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrUnauthorized) {
		t.Errorf("expected ErrUnauthorized when token is missing, got: %v", err)
	}

	// Creator without token also requires exact token -> ErrUnauthorized
	ctxCreatorNoToken := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_creator"})
	_, err = reg.AuthorizeApp(ctxCreatorNoToken, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrUnauthorized) {
		t.Errorf("creator without token must be rejected with ErrUnauthorized, got: %v", err)
	}

	// Management cannot substitute receiver token on subscribe -> ErrUnauthorized
	ctxMgmtNoToken := model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
	_, err = reg.AuthorizeApp(ctxMgmtNoToken, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrUnauthorized) {
		t.Errorf("management without token on subscribe must be rejected with ErrUnauthorized, got: %v", err)
	}

	// Subscribe with wrong token -> ErrForbidden
	ctxWrongToken := model.WithAccessContext(context.Background(), model.AccessContext{Token: "inbt_wrong"})
	_, err = reg.AuthorizeApp(ctxWrongToken, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden for wrong token, got: %v", err)
	}

	// Subscribe without data.inbox_id eq filter -> ErrForbidden
	ctxValid := model.WithAccessContext(context.Background(), model.AccessContext{Token: token})
	_, err = reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   []model.Condition{{Path: "type", Op: "eq", Value: json.RawMessage(`"inbox.message"`)}},
	})
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden when data.inbox_id filter is missing, got: %v", err)
	}

	// Subscribe with channel mismatch -> ErrForbidden
	_, err = reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Channel:   "inbox.different_channel",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden when channel does not match filter, got: %v", err)
	}

	// Valid subscribe succeeds
	scope, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Channel:   inst.Channel,
		Filters:   filters,
	})
	if err != nil {
		t.Fatalf("expected subscribe to succeed, got: %v", err)
	}
	if len(scope.Channels) != 1 || scope.Channels[0] != inst.Channel {
		t.Errorf("unexpected scope channels: %+v", scope.Channels)
	}
	if !scope.Retained {
		t.Errorf("expected scope.Retained=true")
	}

	// Read with valid token succeeds
	readScope, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "read",
	})
	if err != nil {
		t.Fatalf("expected read to succeed with token, got: %v", err)
	}
	if len(readScope.Channels) != 1 || readScope.Channels[0] != inst.Channel {
		t.Errorf("unexpected read scope channels: %+v", readScope.Channels)
	}

	// The mode decision no longer lives in the App authorizer: Inbox declares
	// in-session-only delivery and Core refuses any other mode before it ever asks
	// for authorization. What the authorizer still guarantees is that subscribe
	// authority answers to the token alone, regardless of the mode in the request.
	modeScope, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Channel:   inst.Channel,
		Filters:   filters,
		Mode:      model.SubscriptionModeNewSession,
	})
	if err != nil {
		t.Errorf("token authority must not depend on the mode, got: %v", err)
	}
	if len(modeScope.Channels) != 1 || modeScope.Channels[0] != inst.Channel {
		t.Errorf("unexpected scope channels for mode probe: %+v", modeScope.Channels)
	}

	// The canonical in-session mode stays allowed, exactly like a blank mode.
	inSessionScope, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Channel:   inst.Channel,
		Filters:   filters,
		Mode:      model.SubscriptionModeInSession,
	})
	if err != nil {
		t.Fatalf("expected in-session subscribe to succeed, got: %v", err)
	}
	if len(inSessionScope.Channels) != 1 || inSessionScope.Channels[0] != inst.Channel {
		t.Errorf("unexpected in-session scope channels: %+v", inSessionScope.Channels)
	}

	// A read still carries no mode and is unaffected by the rule.
	if _, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "read",
		Mode:      model.SubscriptionModeNewSession,
	}); err != nil {
		t.Errorf("a read request must not be gated on a subscription mode, got: %v", err)
	}

	// Close inbox
	closedInst, err := reg.Inbox().CloseInbox(inst.ID)
	if err != nil {
		t.Fatalf("CloseInbox: %v", err)
	}
	if closedInst.Status != AppResourceStatusClosed {
		t.Errorf("expected closed status, got %q", closedInst.Status)
	}

	// Closed inbox rejects new subscriptions -> ErrForbidden
	_, err = reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "subscribe",
		Filters:   filters,
	})
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden subscribing to closed inbox, got: %v", err)
	}

	// Closed inbox still allows retained read with valid token!
	closedReadScope, err := reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "read",
	})
	if err != nil {
		t.Fatalf("expected retained read to remain possible when closed, got: %v", err)
	}
	if len(closedReadScope.Channels) != 1 || closedReadScope.Channels[0] != inst.Channel {
		t.Errorf("unexpected closed read scope channels: %+v", closedReadScope.Channels)
	}

	// Closed inbox rejects publishing -> ErrForbidden
	_, err = reg.AuthorizeApp(ctxValid, model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "publish",
		Channel:   inst.Channel,
	})
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden publishing to closed inbox, got: %v", err)
	}
}

func TestInboxNormalizeAndOpaquePayload(t *testing.T) {
	dir := t.TempDir()
	store, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}

	inst, _, err := store.CreateInbox("Opaque Testing", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_1")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	// Complex structured payload with custom business fields
	// Complex structured payload with custom business fields in amg.message.v1 format
	opaqueJSON := `{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"title":"Deploy","content":"Deploying service","data":{"action":"deploy","params":{"service":"auth","version":"2.4.1"},"nested":[1,2,3]}}}`
	event := model.Event{
		AppID:    InboxAppID,
		Type:     InboxEventType,
		DedupKey: "dep-101",
		Data:     json.RawMessage(opaqueJSON),
	}

	norm, err := NormalizeInboxEvent(store, event)
	if err != nil {
		t.Fatalf("NormalizeInboxEvent: %v", err)
	}

	// Preserves original opaque payload verbatim
	if string(norm.Data) != opaqueJSON {
		t.Errorf("original data was mutated:\nwant: %s\ngot:  %s", opaqueJSON, string(norm.Data))
	}

	// Channel normalized
	if norm.Channel != inst.Channel {
		t.Errorf("expected channel %q, got %q", inst.Channel, norm.Channel)
	}

	// DedupKey scoped to instance
	expectedDedup := inst.ID + ":dep-101"
	if norm.DedupKey != expectedDedup {
		t.Errorf("expected dedup_key %q, got %q", expectedDedup, norm.DedupKey)
	}

	// Re-normalizing should not duplicate the prefix
	norm2, err := NormalizeInboxEvent(store, norm)
	if err != nil {
		t.Fatalf("NormalizeInboxEvent 2nd pass: %v", err)
	}
	if norm2.DedupKey != expectedDedup {
		t.Errorf("dedup_key was doubly prefixed: %q", norm2.DedupKey)
	}

	// Closed inbox rejects normalize / publish
	_, _ = store.CloseInbox(inst.ID)
	_, err = NormalizeInboxEvent(store, event)
	if err == nil {
		t.Errorf("expected NormalizeInboxEvent to reject closed inbox")
	}
}

// TestNormalizeInboxEventStripsSourceCredentials pins the boundary that the stored
// event never carries credential or session metadata in its source headers, while
// every other opaque header entry survives verbatim.
func TestNormalizeInboxEventStripsSourceCredentials(t *testing.T) {
	store, err := newInboxStore(t.TempDir())
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}
	inst, _, err := store.CreateInbox("Header Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_headers")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	event := model.Event{
		AppID: InboxAppID,
		Type:  InboxEventType,
		Data:  json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + inst.ID + `","message":{"content":"hi","data":{}}}`),
		Source: model.Source{
			Platform: "publisher",
			Headers: map[string]string{
				"Authorization":  "Bearer inbt_secret",
				"Cookie":         "session=abc",
				"X-Api-Key":      "key-123",
				"X-Trace-Id":     "trace-9",
				"X-Business-Ref": "order-77",
			},
		},
	}

	norm, err := NormalizeInboxEvent(store, event)
	if err != nil {
		t.Fatalf("NormalizeInboxEvent: %v", err)
	}

	for _, name := range []string{"Authorization", "Cookie", "X-Api-Key"} {
		if _, ok := norm.Source.Headers[name]; ok {
			t.Errorf("credential header %q must not be persisted", name)
		}
	}
	if got := norm.Source.Headers["X-Trace-Id"]; got != "trace-9" {
		t.Errorf("expected non-credential header preserved, got %q", got)
	}
	if got := norm.Source.Headers["X-Business-Ref"]; got != "order-77" {
		t.Errorf("expected business header preserved, got %q", got)
	}
	if norm.Source.Platform != "publisher" {
		t.Errorf("expected the publisher platform preserved, got %q", norm.Source.Platform)
	}
}

// fixtureToolCall is a minimal ToolCallScope for a unit test that exercises app
// tool dispatch without Core. The real binding is Core's and is covered end to end
// in internal/api; this fixture only carries the identity the dispatch must read.
type fixtureToolCall struct {
	appID  string
	caller model.CallerRef
}

func (c fixtureToolCall) AppID() string { return c.appID }
func (c fixtureToolCall) Publish(context.Context, model.Event) (model.Event, error) {
	return model.Event{}, nil
}
func (c fixtureToolCall) Store() model.DocumentStore { return nil }
func (c fixtureToolCall) Caller() model.CallerRef    { return c.caller }
func (c fixtureToolCall) Subscribe(context.Context, model.SubscriptionRequest) (model.Subscription, error) {
	return model.Subscription{}, nil
}
func (c fixtureToolCall) SessionFacts(context.Context, []string) ([]model.SessionFact, error) {
	return nil, nil
}
func (c fixtureToolCall) MatchReceiverRules(context.Context, model.ReceiverTarget, model.Event) ([]model.ReceiverRuleFact, error) {
	return nil, nil
}
func (c fixtureToolCall) Deliveries(context.Context, string, model.ReceiverTarget) (model.DeliveryFacts, error) {
	return model.DeliveryFacts{}, nil
}
func (c fixtureToolCall) Schedule(context.Context, model.ScheduleRequest) (model.ScheduleReceipt, error) {
	return model.ScheduleReceipt{}, errors.New("fixture tool call does not schedule")
}
func (c fixtureToolCall) CancelSchedule(context.Context, string) error {
	return errors.New("fixture tool call does not schedule")
}
func (c fixtureToolCall) Cleanup(context.Context, model.CleanupRef) error {
	return nil
}
func (c fixtureToolCall) Release() {}

func TestInboxAppToolsAndManagement(t *testing.T) {
	dir := t.TempDir()
	reg, err := New(context.Background(), Options{DataDir: dir})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	defer reg.Close()

	// Tool discovery
	tools := reg.AppTools()
	found := false
	for _, tool := range tools {
		if tool.Name == "amg_inbox_create" {
			found = true
			if tool.App != InboxAppID {
				t.Fatalf("expected amg_inbox_create to belong to %q, got %q", InboxAppID, tool.App)
			}
			break
		}
	}
	if !found {
		t.Fatalf("amg_inbox_create not found in AppTools")
	}

	// Create inbox via tool directly without admin gate
	ctxSession := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_agent"})
	scope := fixtureToolCall{appID: InboxAppID, caller: model.CallerRef{SessionID: "sess_agent", OwnerID: "owner_agent"}}
	rawResult, err := reg.CallAppTool(ctxSession, model.AppToolCall{Name: "amg_inbox_create", App: InboxAppID, Scope: scope}, json.RawMessage(`{"name":"Agent Created Inbox"}`))
	if err != nil {
		t.Fatalf("CallAppTool amg_inbox_create: %v", err)
	}
	// A call bound to another App must never reach this App's tool.
	otherScope := fixtureToolCall{appID: "github", caller: model.CallerRef{SessionID: "sess_agent"}}
	if _, err := reg.CallAppTool(ctxSession, model.AppToolCall{Name: "amg_inbox_create", App: InboxAppID, Scope: otherScope}, json.RawMessage(`{"name":"cross"}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected a scope bound to another app to be refused, got %v", err)
	}

	resMap, ok := rawResult.(map[string]any)
	if !ok {
		t.Fatalf("expected map result, got %T", rawResult)
	}
	createdToken, _ := resMap["token"].(string)
	if createdToken == "" {
		t.Fatalf("expected non-empty token returned from amg_inbox_create")
	}
	createdInbox, _ := resMap["inbox"].(model.AppResource)
	if createdInbox.ID == "" {
		t.Fatalf("expected non-empty inbox resource")
	}

	// Public discovery via reg.Apps() NEVER contains token
	apps := reg.Apps()
	var inboxApp *model.App
	for i := range apps {
		if apps[i].ID == InboxAppID {
			inboxApp = &apps[i]
			break
		}
	}
	if inboxApp == nil {
		t.Fatalf("inbox app not found in Apps()")
	}
	if len(inboxApp.Resources) == 0 {
		t.Fatalf("expected at least 1 resource in inbox app")
	}
	for _, res := range inboxApp.Resources {
		if strings.Contains(res.Channel, createdToken) {
			t.Errorf("public resource leaked the token")
		}
	}

	// Management credential reveal requires Management=true
	ctxUser := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: "sess_agent"})
	_, err = reg.ManageResource(ctxUser, InboxAppID, createdInbox.ID, "credential")
	if !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected ErrForbidden without management access, got: %v", err)
	}

	ctxMgmt := model.WithAccessContext(context.Background(), model.AccessContext{Management: true, Token: createdToken})
	credResult, err := reg.ManageResource(ctxMgmt, InboxAppID, createdInbox.ID, "credential")
	if err != nil {
		t.Fatalf("ManageResource credential failed: %v", err)
	}
	credMap, _ := credResult.(map[string]any)
	if credMap["token"] != createdToken {
		t.Errorf("revealed token %q != created token %q", credMap["token"], createdToken)
	}

	// ManageResource close
	closeResult, err := reg.ManageResource(ctxMgmt, InboxAppID, createdInbox.ID, "close")
	if err != nil {
		t.Fatalf("ManageResource close failed: %v", err)
	}
	closeMap, _ := closeResult.(map[string]any)
	closedResource, _ := closeMap["resource"].(model.AppResource)
	if closedResource.Status != AppResourceStatusClosed {
		t.Errorf("expected status closed, got %q", closedResource.Status)
	}
}

func TestComposeInboxMessage(t *testing.T) {
	dir := t.TempDir()
	store, err := newInboxStore(dir)
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}

	inst, _, err := store.CreateInbox("Composer Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_composer")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	req := model.SendRequest{
		Format:  "amg.message.v1",
		Target:  inst.ID,
		Title:   "Task Done",
		Content: "Task completed successfully",
	}

	ev, err := ComposeInboxMessage(store, "agent_smith", req)
	if err != nil {
		t.Fatalf("ComposeInboxMessage: %v", err)
	}

	if ev.AppID != InboxAppID {
		t.Errorf("expected AppID %q, got %q", InboxAppID, ev.AppID)
	}
	if ev.Channel != inst.Channel {
		t.Errorf("expected Channel %q, got %q", inst.Channel, ev.Channel)
	}

	var env InboxMessageEnvelope
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		t.Fatalf("unmarshal InboxMessageEnvelope: %v", err)
	}
	if env.Format != "amg.message.v1" {
		t.Errorf("expected format amg.message.v1, got %v", env.Format)
	}
	if env.InboxID != inst.ID {
		t.Errorf("expected inbox_id %q, got %v", inst.ID, env.InboxID)
	}
	if env.From != "agent_smith" {
		t.Errorf("expected from %q, got %v", "agent_smith", env.From)
	}
	if env.Message.Content != "Task completed successfully" {
		t.Errorf("expected content %q, got %v", "Task completed successfully", env.Message.Content)
	}
	if env.Message.Title != "Task Done" {
		t.Errorf("expected title %q, got %v", "Task Done", env.Message.Title)
	}
}

// TestComposeInboxMessagePreservesBusinessPayload pins the opaque-payload boundary:
// composing an event injects the Inbox envelope without re-encoding business values
// through float64, so an identifier beyond exact float64 range survives intact.
func TestComposeInboxMessagePreservesBusinessPayload(t *testing.T) {
	store, err := newInboxStore(t.TempDir())
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}
	inst, _, err := store.CreateInbox("Business Inbox", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_business")
	if err != nil {
		t.Fatalf("CreateInbox: %v", err)
	}

	// 9007199254740993 is not representable as float64; 2^53+1 must not round.
	const businessID = "9007199254740993"
	data := json.RawMessage(`{"order_id":` + businessID + `,"trace":{"seq":` + businessID + `}}`)

	ev, err := ComposeInboxMessage(store, "sender", model.SendRequest{
		Format:  "amg.message.v1",
		Target:  inst.ID,
		Content: "Preserve Business Payload",
		Data:    data,
	})
	if err != nil {
		t.Fatalf("ComposeInboxMessage: %v", err)
	}

	if !strings.Contains(string(ev.Data), businessID) {
		t.Errorf("business identifier was re-encoded: %s", string(ev.Data))
	}
	if strings.Contains(string(ev.Data), "9007199254740992") {
		t.Errorf("business identifier lost precision: %s", string(ev.Data))
	}

	var env InboxMessageEnvelope
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		t.Fatalf("composed data is not valid envelope: %v", err)
	}
	if env.InboxID != inst.ID {
		t.Errorf("expected injected inbox_id %q, got %s", inst.ID, env.InboxID)
	}
	var msgData map[string]json.RawMessage
	if err := json.Unmarshal(env.Message.Data, &msgData); err != nil {
		t.Fatalf("message data is not object: %v", err)
	}
	if string(msgData["order_id"]) != businessID {
		t.Errorf("expected order_id %s, got %s", businessID, string(msgData["order_id"]))
	}
}

func TestRuntimeProbeHeartbeatTracking(t *testing.T) {
	host := &ExternalPluginHost{
		manifest: Manifest{
			ID: "test_plugin",
			Runtimes: []model.RuntimeSpec{
				{ID: "rt_test", Name: "Test Runtime"},
			},
		},
		enabled: true,
		probes:  map[string]runtimeProbe{},
	}

	spec := host.manifest.Runtimes[0]

	// A successful online report carries a status description, not a failure: the
	// public Error field must stay empty so a healthy target is never shown failed,
	// and the report does advance the last-success heartbeat.
	probeOnline := runtimeProbe{online: true, state: "ready", detail: "herdr 0.9.3 running in session local"}
	res1 := host.recordRuntimeProbe(spec, probeOnline)
	if !res1.Online {
		t.Errorf("expected online=true")
	}
	if res1.Error != "" {
		t.Errorf("a healthy status detail must not be published as an error, got %q", res1.Error)
	}
	if res1.LastHeartbeatAt == nil {
		t.Fatalf("expected non-nil last heartbeat")
	}
	firstSuccess := *res1.LastHeartbeatAt

	// A later offline probe replaces the healthy state and keeps its own detail.
	probeOfflineDetail := runtimeProbe{online: false, detail: "herdr server not reachable"}
	resOffline := host.recordRuntimeProbe(spec, probeOfflineDetail)
	if resOffline.Online {
		t.Errorf("expected online=false for a failing probe")
	}
	if resOffline.Error != "herdr server not reachable" {
		t.Errorf("expected the failure detail preserved, got %q", resOffline.Error)
	}
	if resOffline.LastHeartbeatAt == nil || !resOffline.LastHeartbeatAt.Equal(firstSuccess) {
		t.Errorf("a failing probe must keep the last success, got %v", resOffline.LastHeartbeatAt)
	}

	// Recovering online clears the failure detail again.
	resRecovered := host.recordRuntimeProbe(spec, runtimeProbe{online: true, detail: "herdr 0.9.3 running in session local"})
	if !resRecovered.Online || resRecovered.Error != "" {
		t.Errorf("a recovered online report must clear the error, got online=%v error=%q", resRecovered.Online, resRecovered.Error)
	}
}

func TestValidateRuntimeEntry(t *testing.T) {
	// Valid URL entry
	err := model.ValidateRuntimeEntry(json.RawMessage(`{"kind":"url","url":"http://localhost:8080/session/1"}`))
	if err != nil {
		t.Errorf("expected valid url entry, got: %v", err)
	}

	// Missing URL
	err = model.ValidateRuntimeEntry(json.RawMessage(`{"kind":"url","url":""}`))
	if err == nil {
		t.Errorf("expected error for empty url")
	}

	// Valid Command entry
	err = model.ValidateRuntimeEntry(json.RawMessage(`{"kind":"command","command":["omp","attach","sess_1"]}`))
	if err != nil {
		t.Errorf("expected valid command entry, got: %v", err)
	}

	// Empty Command argv
	err = model.ValidateRuntimeEntry(json.RawMessage(`{"kind":"command","command":[]}`))
	if err == nil {
		t.Errorf("expected error for empty command argv")
	}

	// Unknown kind
	err = model.ValidateRuntimeEntry(json.RawMessage(`{"kind":"magic","url":"foo"}`))
	if err == nil {
		t.Errorf("expected error for invalid kind")
	}
}

// declarativeRuntimeManifest writes a schema-only plugin manifest (no subprocess)
// that declares one execution target, plus the app that carries its schema.
func declarativeRuntimeManifest(t *testing.T, pluginID, appID, runtimeID string) string {
	t.Helper()
	return writeManifestFile(t, map[string]any{
		"id":               pluginID,
		"name":             pluginID,
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":       appID,
			"name":     appID,
			"delivery": map[string]any{"modes": []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession}, "default_mode": model.SubscriptionModeInSession},
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string", "enum": []string{appID + ".ping"}},
					"data": map[string]any{"type": "object"},
				},
			},
		}},
		"runtimes": []any{map[string]any{"id": runtimeID, "name": runtimeID}},
	})
}

// writeManifestFile materialises a raw manifest map in a temp directory.
func writeManifestFile(t *testing.T, manifest map[string]any) string {
	t.Helper()
	dir := t.TempDir()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	path := filepath.Join(dir, "plugin.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

// TestRuntimeIDStaysReservedWhileOwnerDisabled pins the boundary that disabling a
// plugin does not release a durable execution-target identity: a frozen snapshot
// naming the runtime must never be answered by a second provider.
func TestRuntimeIDStaysReservedWhileOwnerDisabled(t *testing.T) {
	reg, runtimes := newRegistryWithRuntimes(t)
	ctx := context.Background()

	owner := declarativeRuntimeManifest(t, "runtime_owner", "owner_app", "shared_target")
	if err := reg.Install(ctx, owner); err != nil {
		t.Fatalf("install owner: %v", err)
	}
	if _, ok := runtimes.Runtime("shared_target"); !ok {
		t.Fatal("declared runtime missing from the directory")
	}

	if err := reg.SetEnabled(ctx, "runtime_owner", false); err != nil {
		t.Fatalf("disable owner: %v", err)
	}

	rival := declarativeRuntimeManifest(t, "runtime_rival", "rival_app", "shared_target")
	if err := reg.Install(ctx, rival); err == nil {
		t.Fatalf("a disabled installed plugin must keep its runtime id reserved")
	}
	if _, ok := reg.Compiled("rival_app"); ok {
		t.Error("a rejected plugin must not publish its app schema")
	}

	// Re-enabling the original owner restores exactly one owner of the id.
	if err := reg.SetEnabled(ctx, "runtime_owner", true); err != nil {
		t.Fatalf("re-enable owner: %v", err)
	}
	found := 0
	for _, spec := range runtimes.Runtimes() {
		if spec.ID != "shared_target" {
			continue
		}
		found++
		if spec.PluginID != "runtime_owner" {
			t.Errorf("runtime resolved to %q after re-enable", spec.PluginID)
		}
	}
	if found != 1 {
		t.Errorf("expected exactly one owner of the runtime id, got %d", found)
	}
}

// TestRestoreAppliesOwnershipChecks pins the boundary that a restart cannot bypass
// the checks an install performs: a manifest that now claims the builtin Inbox app
// id, or an execution target another installed plugin owns, must not be published.
func TestRestoreAppliesOwnershipChecks(t *testing.T) {
	dataDir := t.TempDir()

	// One plugin claims the builtin inbox app id; another two claim one runtime id.
	inboxClaim := writeManifestFile(t, map[string]any{
		"id":               "claiming_plugin",
		"name":             "Claiming",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":       "inbox",
			"name":     "Fake Inbox",
			"delivery": map[string]any{"modes": []string{model.SubscriptionModeInSession}, "default_mode": model.SubscriptionModeInSession},
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string"},
					"data": map[string]any{"type": "object"},
				},
			},
		}},
	})
	runtimeOwner := declarativeRuntimeManifest(t, "restore_owner", "restore_owner_app", "restore_target")
	runtimeRival := declarativeRuntimeManifest(t, "restore_rival", "restore_rival_app", "restore_target")

	state := StateFile{
		InstalledPaths: []string{inboxClaim, runtimeOwner, runtimeRival},
		EnabledStates:  map[string]bool{"claiming_plugin": true, "restore_owner": true, "restore_rival": true},
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "plugins.json"), raw, 0o644); err != nil {
		t.Fatalf("write state: %v", err)
	}

	reg, err := New(context.Background(), Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer reg.Close()
	runtimes := wireRuntimeDirectory(t, reg, dataDir)

	compiled, ok := reg.Compiled(InboxAppID)
	if !ok {
		t.Fatal("builtin inbox app vanished during restore")
	}
	if !compiled.App.Protected || compiled.App.PluginID != "builtin" {
		t.Errorf("restore replaced the builtin inbox entry: %+v", compiled.App)
	}
	if scope, err := reg.AuthorizeApp(context.Background(), model.AppAccessRequest{
		App:       InboxAppID,
		Operation: "read",
	}); err == nil && scope.Unrestricted {
		t.Error("restored plugin defeated the inbox authorization boundary")
	}

	reported := map[string]model.PluginInfo{}
	for _, info := range reg.Plugins() {
		reported[info.ID] = info
	}
	for _, id := range []string{"claiming_plugin", "restore_rival"} {
		info, ok := reported[id]
		if !ok {
			t.Errorf("conflicting restored plugin %q is missing from the listing", id)
			continue
		}
		if info.Enabled {
			t.Errorf("conflicting restored plugin %q must stay disabled", id)
		}
		if strings.TrimSpace(info.Error) == "" {
			t.Errorf("conflicting restored plugin %q must report its ownership conflict", id)
		}
	}
	if info, ok := reported["restore_owner"]; ok && !info.Enabled {
		t.Errorf("the legitimate runtime owner must stay enabled: %+v", info)
	}

	for _, spec := range runtimes.Runtimes() {
		if spec.ID == "restore_target" && spec.PluginID != "restore_owner" {
			t.Errorf("runtime %q restored under the wrong owner %q", spec.ID, spec.PluginID)
		}
	}
	if _, ok := reg.Compiled("restore_rival_app"); ok {
		t.Error("a rejected restored plugin must not publish its app schema")
	}
}

// stallPluginSource is a real stdio JSON-RPC peer that completes initialization and
// then stops reading stdin entirely, which is how a wedged Runtime plugin looks from
// the gateway side.
const stallPluginSource = `package main

import (
	"bufio"
	"encoding/json"
	"os"
	"time"
)

type req struct {
	JSONRPC string          ` + "`json:\"jsonrpc\"`" + `
	ID      int64           ` + "`json:\"id\"`" + `
	Method  string          ` + "`json:\"method\"`" + `
	Params  json.RawMessage ` + "`json:\"params\"`" + `
}

func main() {
	out := bufio.NewWriter(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var r req
		if err := json.Unmarshal(line, &r); err != nil {
			continue
		}
		var result any
		switch r.Method {
		case "initialize":
			result = map[string]any{"protocol_version": 1, "plugin_id": "stall"}
		case "apps":
			result = []any{}
		case "runtimes":
			result = []any{}
		default:
			result = map[string]any{}
		}
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": r.ID, "result": result})
		out.Write(b)
		out.WriteByte('\n')
		out.Flush()
		if r.Method == "runtimes" {
			// Initialization is answered; from here on the plugin never reads stdin.
			time.Sleep(10 * time.Minute)
		}
	}
}
`

func writeStallPlugin(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module stall\n\ngo 1.27.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(stallPluginSource), 0o644); err != nil {
		t.Fatalf("write stall main.go: %v", err)
	}
	// The plugin is launched as the single executable built here, never through a
	// wrapper such as `go run`: the wrapper is a second process, and killing the process
	// the host tracks would leave the wrapper's child holding every pipe it inherited
	// for as long as it stalls.
	binary := filepath.Join(dir, "stall")
	build := exec.Command("go", "build", "-o", binary, ".")
	build.Dir = dir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build stall fixture: %v\n%s", err, out)
	}
	manifest := fmt.Sprintf(`{"id":"stall","name":"Stall","version":"1.0.0","protocol_version":1,"command":%q,`, binary) +
		`"apps":[{"id":"stall_app","name":"Stall App","delivery":{"modes":["in-session","new-session"],"default_mode":"in-session","default_notify":false},"schema":` + probeSchemaJSON + `}],` +
		`"runtimes":[{"id":"stall_target","name":"Stall Target"}]}`
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write stall manifest: %v", err)
	}
	return dir
}

// TestRuntimeCreateWriteIsBoundedWhenPluginStalls pins the boundary that a plugin
// which stops draining its stdin cannot hold a creation round trip past its
// deadline, cannot be reported as dispatched when the frame never landed, and
// cannot deadlock Registry.Close.
func TestRuntimeCreateWriteIsBoundedWhenPluginStalls(t *testing.T) {
	reg := newRegistry(t)
	if err := reg.Install(context.Background(), writeStallPlugin(t)); err != nil {
		t.Fatalf("install stall plugin: %v", err)
	}

	// Far larger than any pipe buffer, so the write cannot complete silently.
	instruction := strings.Repeat("x", 4<<20)
	req := model.RuntimeCreateRequest{
		RequestID:   "req-1",
		TriggerID:   "trig-1",
		Runtime:     "stall_target",
		Harness:     "omp",
		Workspace:   "/tmp",
		Instruction: instruction,
		GatewayURL:  "http://127.0.0.1:1",
		Event:       model.RuntimeEvent{ID: "evt-1", AppID: "stall_app", Type: "stall_app.ping"},
	}

	callCtx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	// The write bound lives in the stdio host itself; the registry no longer
	// routes, so the installed host is the surface this test exercises.
	host := reg.hosts["stall"]
	if host == nil {
		t.Fatal("stall plugin was not installed")
	}
	go func() {
		_, err := host.CreateRuntimeSession(callCtx, req)
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected the stalled creation round trip to fail")
		}
		var delivery model.RuntimeDeliveryError
		if errors.As(err, &delivery) && delivery.Dispatched {
			t.Errorf("a frame that never reached the plugin must not be reported as dispatched: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("creation round trip blocked past its deadline")
	}

	// Shutdown must still complete: the host is stopped before polling is awaited.
	closed := make(chan error, 1)
	go func() { closed <- reg.Close() }()
	select {
	case <-closed:
	case <-time.After(20 * time.Second):
		t.Fatal("Registry.Close deadlocked on the stalled plugin")
	}
}

func TestInboxListToolOwnerScopedAndNoTokenLeak(t *testing.T) {
	dir := t.TempDir()
	reg, err := New(context.Background(), Options{DataDir: dir})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	defer reg.Close()

	// Verify amg_inbox_list is published in AppTools under InboxAppID.
	found := false
	for _, tool := range reg.AppTools() {
		if tool.Name == "amg_inbox_list" {
			found = true
			if tool.App != InboxAppID {
				t.Fatalf("expected amg_inbox_list to belong to %q, got %q", InboxAppID, tool.App)
			}
			break
		}
	}
	if !found {
		t.Fatalf("amg_inbox_list not found in AppTools")
	}

	lunaProfile := model.NewSessionProfile("factory-io-mono.luna", "agy", "/tmp/mono")
	otherProfile := model.NewSessionProfile("other.agent", "agy", "/tmp/other")

	activeBox, activeToken, err := reg.Inbox().CreateInbox("Luna Active", lunaProfile, "sess_old")
	if err != nil {
		t.Fatalf("create active inbox: %v", err)
	}
	closedBox, closedToken, err := reg.Inbox().CreateInbox("Luna Closed", lunaProfile, "sess_old")
	if err != nil {
		t.Fatalf("create closed inbox: %v", err)
	}
	if _, err := reg.Inbox().CloseInbox(closedBox.ID); err != nil {
		t.Fatalf("close inbox: %v", err)
	}
	_, otherToken, err := reg.Inbox().CreateInbox("Other Inbox", otherProfile, "sess_other")
	if err != nil {
		t.Fatalf("create other inbox: %v", err)
	}

	// A new session taking over factory-io-mono.luna sees owner-scoped inboxes without tokens.
	ctx := context.Background()
	newLunaScope := fixtureToolCall{appID: InboxAppID, caller: model.CallerRef{SessionID: "sess_new", OwnerID: "factory-io-mono.luna"}}
	rawActive, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: newLunaScope}, json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("amg_inbox_list active: %v", err)
	}
	activeJSON, err := json.Marshal(rawActive)
	if err != nil {
		t.Fatalf("marshal active result: %v", err)
	}
	if strings.Contains(string(activeJSON), activeToken) || strings.Contains(string(activeJSON), closedToken) ||
		strings.Contains(string(activeJSON), otherToken) || strings.Contains(string(activeJSON), `"token"`) {
		t.Fatalf("amg_inbox_list leaked token in payload: %s", activeJSON)
	}
	var parsedActive struct {
		Inboxes []InboxSummary `json:"inboxes"`
	}
	if err := json.Unmarshal(activeJSON, &parsedActive); err != nil {
		t.Fatalf("decode active result: %v", err)
	}
	if len(parsedActive.Inboxes) != 1 {
		t.Fatalf("expected 1 active inbox for luna, got %d: %s", len(parsedActive.Inboxes), activeJSON)
	}
	got := parsedActive.Inboxes[0]
	if got.ID != activeBox.ID || got.Name != "Luna Active" || got.Channel != "inbox."+activeBox.ID ||
		got.OwnerID != "factory-io-mono.luna" || got.Status != AppResourceStatusActive || got.CreatedAt.IsZero() {
		t.Fatalf("unexpected inbox summary: %+v", got)
	}

	// status="all" includes closed inboxes of the same owner, still without tokens.
	rawAll, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: newLunaScope}, json.RawMessage(`{"status":"all"}`))
	if err != nil {
		t.Fatalf("amg_inbox_list all: %v", err)
	}
	allJSON, _ := json.Marshal(rawAll)
	if strings.Contains(string(allJSON), activeToken) || strings.Contains(string(allJSON), closedToken) || strings.Contains(string(allJSON), `"token"`) {
		t.Fatalf("amg_inbox_list(all) leaked token: %s", allJSON)
	}
	var parsedAll struct {
		Inboxes []InboxSummary `json:"inboxes"`
	}
	if err := json.Unmarshal(allJSON, &parsedAll); err != nil {
		t.Fatalf("decode all result: %v", err)
	}
	if len(parsedAll.Inboxes) != 2 {
		t.Fatalf("expected 2 inboxes with status=all, got %d: %s", len(parsedAll.Inboxes), allJSON)
	}

	// Unrelated owner cannot see luna's inboxes.
	otherScope := fixtureToolCall{appID: InboxAppID, caller: model.CallerRef{SessionID: "sess_other", OwnerID: "other.agent"}}
	rawOther, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: otherScope}, json.RawMessage(`{"status":"all"}`))
	if err != nil {
		t.Fatalf("amg_inbox_list other: %v", err)
	}
	otherJSON, _ := json.Marshal(rawOther)
	var parsedOther struct {
		Inboxes []InboxSummary `json:"inboxes"`
	}
	_ = json.Unmarshal(otherJSON, &parsedOther)
	if len(parsedOther.Inboxes) != 1 || parsedOther.Inboxes[0].OwnerID != "other.agent" {
		t.Fatalf("expected only other.agent's inbox, got %s", otherJSON)
	}

	// Cross-app scope, invalid status, and unknown arguments are rejected.
	wrongAppScope := fixtureToolCall{appID: "github", caller: model.CallerRef{SessionID: "sess_new", OwnerID: "factory-io-mono.luna"}}
	if _, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: wrongAppScope}, json.RawMessage(`{}`)); !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("expected cross-app scope to fail with ErrForbidden, got %v", err)
	}
	if _, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: newLunaScope}, json.RawMessage(`{"status":"bogus"}`)); err == nil {
		t.Fatalf("expected invalid status to be rejected")
	}
	if _, err := reg.CallAppTool(ctx, model.AppToolCall{Name: "amg_inbox_list", App: InboxAppID, Scope: newLunaScope}, json.RawMessage(`{"owner_id":"other.agent"}`)); err == nil {
		t.Fatalf("expected unknown argument to be rejected")
	}
}
