package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestInboxReadableIDAndResolve(t *testing.T) {
	reg := newRegistry(t)
	profile := model.NewSessionProfile("owner_a", "omp", "/tmp/w")
	otherProfile := model.NewSessionProfile("owner_b", "omp", "/tmp/w")

	// Omitted id falls back to inb_<hex>.
	gen, _, err := reg.Inbox().CreateInbox("Generated", profile, "sess_a")
	if err != nil {
		t.Fatalf("CreateInbox(generated): %v", err)
	}
	if !strings.HasPrefix(gen.ID, "inb_") {
		t.Fatalf("expected generated inb_ id, got %q", gen.ID)
	}

	// Readable slug id accepted.
	alerts, _, err := reg.Inbox().CreateInboxWithID("ops-alerts", "Shared Name", profile, "sess_a")
	if err != nil {
		t.Fatalf("CreateInboxWithID(ops-alerts): %v", err)
	}
	if alerts.ID != "ops-alerts" || alerts.Channel != "inbox.ops-alerts" {
		t.Fatalf("unexpected readable inbox: %+v", alerts)
	}

	// Duplicate id rejected with model.ErrConflict even after closing.
	if _, _, err := reg.Inbox().CreateInboxWithID("ops-alerts", "Dup", profile, "sess_a"); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected ErrConflict on duplicate readable id, got %v", err)
	}
	if _, err := reg.Inbox().CloseInbox("ops-alerts"); err != nil {
		t.Fatalf("CloseInbox: %v", err)
	}
	if _, _, err := reg.Inbox().CreateInboxWithID("ops-alerts", "DupClosed", profile, "sess_a"); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected ErrConflict on closed duplicate id, got %v", err)
	}

	// Invalid / reserved ids rejected.
	for _, bad := range []string{"Ops-Alerts", "inbox.foo", "agent.luna", "session.s1", " ops", "ops.dot"} {
		if _, _, err := reg.Inbox().CreateInboxWithID(bad, "Bad", profile, "sess_a"); err == nil {
			t.Errorf("CreateInboxWithID(%q) succeeded, want error", bad)
		}
	}

	// Tool call with readable id works via Registry.
	scope := &stubToolScope{appID: InboxAppID, caller: model.CallerRef{SessionID: "sess_a", OwnerID: "owner_a"}}
	res, err := reg.CallAppTool(context.Background(), model.AppToolCall{Name: "amg_inbox_create", App: InboxAppID, Scope: scope}, json.RawMessage(`{"id":"build-feed","name":"Shared Name"}`))
	if err != nil {
		t.Fatalf("amg_inbox_create with id failed: %v", err)
	}
	resMap, ok := res.(map[string]any)
	if !ok {
		t.Fatalf("unexpected tool result type: %T", res)
	}
	if got := resMap["inbox"].(model.AppResource); got.ID != "build-feed" {
		t.Fatalf("expected inbox id build-feed, got %q", got.ID)
	}

	// ResolveInbox by exact id and inbox.<id>.
	resolved, err := reg.ResolveInbox("ops-alerts", "sess_a", "owner_a")
	if err != nil || resolved.ID != "ops-alerts" {
		t.Fatalf("ResolveInbox(exact id) = (%+v, %v)", resolved, err)
	}
	resolved, err = reg.ResolveInbox("inbox.build-feed", "sess_b", "owner_b")
	if err != nil || resolved.ID != "build-feed" {
		t.Fatalf("ResolveInbox(inbox.<id>) = (%+v, %v)", resolved, err)
	}

	// Ambiguous display name within owner_a returns *model.AmbiguousError.
	_, err = reg.ResolveInbox("Shared Name", "sess_a", "owner_a")
	if !errors.Is(err, model.ErrAmbiguous) {
		t.Fatalf("expected ErrAmbiguous, got %v", err)
	}
	var amb *model.AmbiguousError
	if !errors.As(err, &amb) || strings.Join(amb.Candidates, ",") != "build-feed,ops-alerts" {
		t.Fatalf("unexpected ambiguous error: %#v", amb)
	}

	// Same name owned uniquely by owner_b resolves cleanly.
	other, _, err := reg.Inbox().CreateInboxWithID("other-shared", "Shared Name", otherProfile, "sess_b")
	if err != nil {
		t.Fatal(err)
	}
	resolved, err = reg.ResolveInbox("Shared Name", "sess_b", "owner_b")
	if err != nil || resolved.ID != other.ID {
		t.Fatalf("ResolveInbox(unique owned name) = (%+v, %v)", resolved, err)
	}
}

type stubToolScope struct {
	model.ToolCallScope
	appID  string
	caller model.CallerRef
}

func (s *stubToolScope) AppID() string           { return s.appID }
func (s *stubToolScope) Caller() model.CallerRef { return s.caller }
func (s *stubToolScope) Release()                {}
