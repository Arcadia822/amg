package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestInboxRejectsNonCanonicalInboxID pins the one identifier both sides of an Inbox
// delivery must agree on. The stored payload is preserved verbatim and a stored
// filter is matched against it verbatim, so an identifier that only resolves after
// trimming would be authorized under the canonical channel and then never match a
// canonical filter. It is refused instead of being silently rewritten, and business
// values keep their exact bytes.
func TestInboxRejectsNonCanonicalInboxID(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()
	instance, token, err := reg.Inbox().CreateInbox("Semantic", model.NewSessionProfile("test_owner", "omp", "/tmp/w"), "sess_owner")
	if err != nil {
		t.Fatalf("create inbox: %v", err)
	}

	padded := model.Event{
		AppID: InboxAppID,
		Type:  InboxEventType,
		Data:  json.RawMessage(`{"format":"amg.message.v1","inbox_id":" ` + instance.ID + ` ","message":{"content":"hi","data":{}}}`),
	}
	if _, err := reg.Normalize(InboxAppID, padded); err == nil {
		t.Error("expected a padded data.inbox_id to be refused")
	}

	canonical := model.Event{
		AppID: InboxAppID,
		Type:  InboxEventType,
		Data:  json.RawMessage(`{"format":"amg.message.v1","inbox_id":"` + instance.ID + `","message":{"content":"hi","data":{}},"order_id":" 7 "}`),
	}
	normalized, err := reg.Normalize(InboxAppID, canonical)
	if err != nil {
		t.Fatalf("expected the canonical identifier to normalize: %v", err)
	}
	if normalized.Channel != instance.Channel {
		t.Errorf("expected the canonical channel %q, got %q", instance.Channel, normalized.Channel)
	}
	var data map[string]json.RawMessage
	if err := json.Unmarshal(normalized.Data, &data); err != nil {
		t.Fatalf("unmarshal normalized data: %v", err)
	}
	if string(data["inbox_id"]) != `"`+instance.ID+`"` {
		t.Errorf("expected the canonical identifier preserved, got %s", data["inbox_id"])
	}
	if string(data["order_id"]) != `" 7 "` {
		t.Errorf("expected business values to keep their exact bytes, got %s", data["order_id"])
	}

	// The same rule governs the filters an authorization is decided on: a value that
	// differs from the canonical identifier is refused for every operation that
	// binds a scope to an Inbox.
	reader := model.WithAccessContext(ctx, model.AccessContext{Token: token})
	paddedFilter := []model.Condition{{
		Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`" ` + instance.ID + ` "`),
	}}
	for _, op := range []string{"subscribe", "read", "publish"} {
		if _, err := reg.AuthorizeApp(reader, model.AppAccessRequest{
			App: InboxAppID, Operation: op, Filters: paddedFilter,
		}); !errors.Is(err, model.ErrForbidden) {
			t.Errorf("expected %s with a padded data.inbox_id to be forbidden, got %v", op, err)
		}
	}

	// The canonical identifier keeps working unchanged.
	canonicalFilter := []model.Condition{{
		Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`"` + instance.ID + `"`),
	}}
	for _, op := range []string{"subscribe", "read", "publish"} {
		scope, err := reg.AuthorizeApp(reader, model.AppAccessRequest{
			App: InboxAppID, Operation: op, Filters: canonicalFilter,
		})
		if err != nil {
			t.Errorf("expected %s with a canonical data.inbox_id to be authorized, got %v", op, err)
			continue
		}
		if len(scope.Channels) != 1 || scope.Channels[0] != instance.Channel {
			t.Errorf("expected %s scoped to the canonical channel %q, got %v", op, instance.Channel, scope.Channels)
		}
	}
}
