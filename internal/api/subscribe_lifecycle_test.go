package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// TestCallSubscribeLifecycleBoundary pins the tool boundary of the optional
// lifecycle fields: omitted fields take their typed defaults, while an explicit
// null, a wrong type, an unknown field, or a deadline that can never describe a
// future wait is refused instead of being silently reinterpreted.
func TestCallSubscribeLifecycleBoundary(t *testing.T) {
	ctx := context.Background()
	tools, _, session := newToolEnv(t)

	created, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(`{"app":"github","mode":"in-session"}`))
	if err != nil {
		t.Fatalf("expected the omitted lifecycle fields to take their defaults, got %v", err)
	}
	record := created.(model.Subscription)
	if record.Once || record.Deadline != "" {
		t.Fatalf("an omitted once/deadline must stay false and unstated, got %+v", record)
	}
	if record.Status != model.SubscriptionStatusActive {
		t.Fatalf("a new subscription must start active, got %q", record.Status)
	}

	for _, tc := range []struct{ name, args, want string }{
		{"null once", `{"app":"github","once":null}`, "once must be a boolean"},
		{"null deadline", `{"app":"github","deadline":null}`, "deadline must be an RFC3339 timestamp"},
		{"empty deadline", `{"app":"github","deadline":""}`, "omit the field"},
		{"blank deadline", `{"app":"github","deadline":"   "}`, "omit the field"},
		{"non-boolean once", `{"app":"github","once":"yes"}`, "invalid amg_subscribe arguments"},
		{"non-string deadline", `{"app":"github","deadline":123}`, "invalid amg_subscribe arguments"},
		{"server-owned status", `{"app":"github","status":"consumed"}`, "unknown argument"},
		{"malformed deadline", `{"app":"github","deadline":"soon"}`, "deadline must be an RFC3339 timestamp"},
		{"passed deadline", `{"app":"github","deadline":"` + time.Now().UTC().Add(-time.Minute).Format(time.RFC3339) + `"}`, "not in the future"},
	} {
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(tc.args)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("the tool boundary must refuse %s with %q, got %v", tc.name, tc.want, err)
		}
	}

	deadline := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	withLifecycle, err := tools.Call(ctx, session.ID, "amg_subscribe",
		json.RawMessage(`{"app":"github","once":true,"deadline":"`+deadline+`"}`))
	if err != nil {
		t.Fatalf("a stated future deadline must be accepted: %v", err)
	}
	stated := withLifecycle.(model.Subscription)
	if !stated.Once || stated.Deadline == "" || stated.Status != model.SubscriptionStatusActive {
		t.Fatalf("the created record must report the stated lifecycle, got %+v", stated)
	}
	listed, err := tools.Call(ctx, session.ID, "amg_subscriptions", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	found := false
	for _, managed := range listed.([]model.Subscription) {
		if managed.ID != stated.ID {
			continue
		}
		found = true
		if !managed.Once || managed.Deadline != stated.Deadline || managed.Status != model.SubscriptionStatusActive {
			t.Fatalf("the expiry overview must report the lifecycle fact, got %+v", managed)
		}
	}
	if !found {
		t.Fatalf("the stated subscription must be listed")
	}
}

// TestSubscribeSchemaExposesLifecycleFields pins the published definition every
// host derives: once and deadline are typed optional properties, and the server
// owned status stays out of the request shape.
func TestSubscribeSchemaExposesLifecycleFields(t *testing.T) {
	var subscribe map[string]any
	for _, definition := range Definitions(catalogFixture()) {
		if definition["name"] == "amg_subscribe" {
			subscribe = definition["inputSchema"].(map[string]any)
		}
	}
	if subscribe == nil {
		t.Fatalf("the published definitions must declare amg_subscribe")
	}
	properties := subscribe["properties"].(map[string]any)
	once, ok := properties["once"].(map[string]any)
	if !ok || once["type"] != "boolean" {
		t.Fatalf("once must be a published boolean property, got %+v", properties["once"])
	}
	deadline, ok := properties["deadline"].(map[string]any)
	if !ok || deadline["type"] != "string" {
		t.Fatalf("deadline must be a published string property, got %+v", properties["deadline"])
	}
	if _, stated := properties["status"]; stated {
		t.Fatalf("status is server owned and must not be a request property")
	}
}

// TestSubscriptionRequestStrictLifecycleDecode pins the management/configuration
// decoder that the REST routes and the config file share: null, unknown and
// wrongly typed lifecycle fields are refused exactly as the tool surface refuses
// them, and a valid request decodes both fields.
func TestSubscriptionRequestStrictLifecycleDecode(t *testing.T) {
	for _, tc := range []struct{ name, raw, want string }{
		{"null once", `{"mode":"in-session","app":"github","once":null}`, "once must be a boolean"},
		{"null deadline", `{"mode":"in-session","app":"github","deadline":null}`, "deadline must be an RFC3339 timestamp"},
		{"case-variant null once", `{"mode":"in-session","app":"github","Once":null}`, "once must be a boolean"},
		{"case-variant null deadline", `{"mode":"in-session","app":"github","Deadline":null}`, "deadline must be an RFC3339 timestamp"},
		{"empty deadline", `{"mode":"in-session","app":"github","deadline":""}`, "omit the field"},
		{"non-boolean once", `{"mode":"in-session","app":"github","once":"yes"}`, "cannot unmarshal string"},
		{"non-string deadline", `{"mode":"in-session","app":"github","deadline":42}`, "cannot unmarshal number"},
		{"server-owned status", `{"mode":"in-session","app":"github","status":"active"}`, "unknown field"},
	} {
		var request model.SubscriptionRequest
		if err := json.Unmarshal([]byte(tc.raw), &request); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("the shared request decoder must refuse %s with %q, got %v", tc.name, tc.want, err)
		}
	}

	deadline := time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	var request model.SubscriptionRequest
	if err := json.Unmarshal([]byte(`{"mode":"in-session","app":"github","once":true,"deadline":"`+deadline+`"}`), &request); err != nil {
		t.Fatalf("a valid lifecycle request must decode: %v", err)
	}
	if !request.Once || request.Deadline != deadline {
		t.Fatalf("the decoded request must keep its lifecycle fields, got %+v", request)
	}
	record := request.Subscription()
	if !record.Once || record.Deadline != deadline {
		t.Fatalf("the built record must keep its lifecycle fields, got %+v", record)
	}
}
