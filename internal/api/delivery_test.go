package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// deliveryHTTPEnv starts one isolated HTTP surface over a real Core service, so the
// management route decodes and stores exactly what a caller sends.
func deliveryHTTPEnv(t *testing.T) string {
	t.Helper()
	svc, err := core.New(context.Background(), core.Options{DataDir: t.TempDir(), Catalog: catalogFixture()})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{
		ID: "sess_delivery_http", Title: "Delivery HTTP",
	}); err != nil {
		t.Fatalf("failed to register session: %v", err)
	}
	registry, err := plugin.New(context.Background(), plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("failed to create the plugin registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	server, err := New(svc, registry)
	if err != nil {
		t.Fatalf("failed to build the gateway surface: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return ts.URL
}

func deliveryHTTPDo(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("failed to build %s %s: %v", method, url, err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read the response: %v", err)
	}
	return resp.StatusCode, string(raw)
}

// TestDeliveryPolicyHTTPStrictness holds the management route to the same contract
// the tool surface gives a model: unknown keys, explicit nulls, an incomplete or
// impossible quiet period, and a window outside the published range are refused
// instead of being silently defaulted.
func TestDeliveryPolicyHTTPStrictness(t *testing.T) {
	base := deliveryHTTPEnv(t)
	post := func(body string) (int, string) {
		t.Helper()
		return deliveryHTTPDo(t, http.MethodPost, base+"/api/v1/subscriptions", body)
	}

	for _, tc := range []struct{ name, body, want string }{
		{
			"unknown subscription key",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-polcy":{"window-seconds":5}}`,
			"unknown field",
		},
		{
			"unknown policy key",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-second":5}}`,
			"delivery-policy.window-second",
		},
		{
			"null policy",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":null}`,
			"delivery-policy must be a JSON object, got null",
		},
		{
			"null window",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":null}}`,
			"delivery-policy.window-seconds must be an integer of at least 0, got null",
		},
		{
			"null quiet period",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":null}}`,
			"delivery-policy.dnd must be an object, got null",
		},
		{
			"null quiet field",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":null}}}`,
			"delivery-policy.dnd.tz must be a string, got null",
		},
		{
			"unknown quiet key",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":"UTC","zone":"UTC"}}}`,
			"delivery-policy.dnd.zone",
		},
		{
			"missing time zone",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00"}}}`,
			"delivery-policy.dnd.tz is required",
		},
		{
			"empty quiet period",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"09:00","end":"09:00","tz":"UTC"}}}`,
			"delivery-policy.dnd.start and delivery-policy.dnd.end must differ",
		},
		{
			"unknown zone",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":"Mars/Olympus"}}}`,
			"not an IANA zone",
		},
		{
			"malformed clock",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"24:00","end":"08:00","tz":"UTC"}}}`,
			"delivery-policy.dnd.start",
		},
		{
			"window above range",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":86401}}`,
			"delivery-policy.window-seconds must be between 0 and 86400",
		},
		{
			"negative window",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":-1}}`,
			"delivery-policy.window-seconds must be between 0 and 86400",
		},
		{
			"signed hour",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"+1:00","end":"08:00","tz":"UTC"}}}`,
			"delivery-policy.dnd.start",
		},
		{
			"negative zero hour",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"-0:00","end":"08:00","tz":"UTC"}}}`,
			"delivery-policy.dnd.start",
		},
		{
			"host local zone",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":"Local"}}}`,
			"explicit IANA zone",
		},
		{
			"fractional window",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":1.5}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"rounded fraction",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":1.0000000000000001}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"underflow exponent",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":1e-9999}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"minimum exponent",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":1.0e-9223372036854775807}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"maximum exponent",
			`{"owner_id":"sess_delivery_http","app":"github","delivery-policy":{"window-seconds":1e9223372036854775807}}`,
			"delivery-policy.window-seconds is outside the supported integer range",
		},
	} {
		status, body := post(tc.body)
		if status != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got %d (%s)", tc.name, status, body)
		}
		if !strings.Contains(body, tc.want) {
			t.Fatalf("%s: expected %q, got %s", tc.name, tc.want, body)
		}
	}

	// A legal policy round-trips through the route with exactly the stated fields.
	status, body := post(`{"owner_id":"sess_delivery_http","app":"github","mode":"in-session","filters":[],"enable-notify":true,"delivery-policy":{"window-seconds":45,"dnd":{"start":"22:00","end":"08:00","tz":"Asia/Shanghai"}}}`)
	if status != http.StatusOK {
		t.Fatalf("expected a valid policy to be accepted, got %d (%s)", status, body)
	}
	var created model.Subscription
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		t.Fatalf("failed to decode the created subscription: %v", err)
	}
	assertDeliveryPolicy(t, created.DeliveryPolicy, 45, "22:00", "08:00", "Asia/Shanghai")

	status, body = deliveryHTTPDo(t, http.MethodGet, base+"/api/v1/subscriptions?owner_id=sess_delivery_http", "")
	if status != http.StatusOK {
		t.Fatalf("failed to list subscriptions: %d (%s)", status, body)
	}
	var listed []model.Subscription
	if err := json.Unmarshal([]byte(body), &listed); err != nil {
		t.Fatalf("failed to decode the listing: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != created.ID {
		t.Fatalf("expected the created subscription in the listing, got %+v", listed)
	}
	assertDeliveryPolicy(t, listed[0].DeliveryPolicy, 45, "22:00", "08:00", "Asia/Shanghai")

	// The published `integer` schema also accepts a mathematically integral float,
	// so the route normalizes it instead of refusing a schema-valid request.
	status, body = post(`{"owner_id":"sess_delivery_http","id":"sub_delivery_float","app":"github","mode":"in-session","filters":[],"delivery-policy":{"window-seconds":1.0}}`)
	if status != http.StatusOK {
		t.Fatalf("expected an integral float window to be accepted, got %d (%s)", status, body)
	}
	var integral model.Subscription
	if err := json.Unmarshal([]byte(body), &integral); err != nil {
		t.Fatalf("failed to decode the integral-float subscription: %v", err)
	}
	if integral.DeliveryPolicy == nil || integral.DeliveryPolicy.WindowSeconds != 1 {
		t.Fatalf("expected the integral float to normalize to 1, got %+v", integral.DeliveryPolicy)
	}
}

func assertDeliveryPolicy(t *testing.T, policy *model.DeliveryPolicy, window int, start, end, zone string) {
	t.Helper()
	if policy == nil {
		t.Fatalf("expected a stored delivery policy, got none")
	}
	if policy.WindowSeconds != window {
		t.Fatalf("expected window-seconds %d, got %+v", window, policy)
	}
	if policy.DND == nil || policy.DND.Start != start || policy.DND.End != end || policy.DND.TZ != zone {
		t.Fatalf("expected quiet period %s-%s %s, got %+v", start, end, zone, policy.DND)
	}
}

// TestDeliveryPolicyToolStrictness holds amg_subscribe to the same contract through
// the tool surface, including the nested strictness a model relies on to learn it
// misspelled a field instead of configuring the wrong protection.
func TestDeliveryPolicyToolStrictness(t *testing.T) {
	ctx := context.Background()
	tools, _, session := newToolEnv(t)

	for _, tc := range []struct{ name, args, want string }{
		{
			"unknown policy key",
			`{"app":"github","delivery-policy":{"window-second":5}}`,
			`unknown argument "delivery-policy.window-second"`,
		},
		{
			"null policy",
			`{"app":"github","delivery-policy":null}`,
			"delivery-policy must be a JSON object",
		},
		{
			"null window",
			`{"app":"github","delivery-policy":{"window-seconds":null}}`,
			"delivery-policy.window-seconds must be an integer of at least 0, got null",
		},
		{
			"null quiet period",
			`{"app":"github","delivery-policy":{"dnd":null}}`,
			"delivery-policy.dnd must be an object, got null",
		},
		{
			"missing time zone",
			`{"app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00"}}}`,
			"delivery-policy.dnd.tz is required",
		},
		{
			"equal bounds",
			`{"app":"github","delivery-policy":{"dnd":{"start":"09:00","end":"09:00","tz":"UTC"}}}`,
			"must differ",
		},
		{
			"window above range",
			`{"app":"github","delivery-policy":{"window-seconds":86401}}`,
			"between 0 and 86400",
		},
		{
			"read-only delivery state",
			`{"app":"github","delivery":{"state":"dispatched"}}`,
			`unknown argument "delivery"`,
		},
		{
			"signed hour",
			`{"app":"github","delivery-policy":{"dnd":{"start":"+1:00","end":"08:00","tz":"UTC"}}}`,
			"delivery-policy.dnd.start",
		},
		{
			"host local zone",
			`{"app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":"Local"}}}`,
			"explicit IANA zone",
		},
		{
			"fractional window",
			`{"app":"github","delivery-policy":{"window-seconds":1.5}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"rounded fraction",
			`{"app":"github","delivery-policy":{"window-seconds":1.0000000000000001}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"underflow exponent",
			`{"app":"github","delivery-policy":{"window-seconds":1e-9999}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"minimum exponent",
			`{"app":"github","delivery-policy":{"window-seconds":1.0e-9223372036854775807}}`,
			"delivery-policy.window-seconds must be an integer",
		},
		{
			"maximum exponent",
			`{"app":"github","delivery-policy":{"window-seconds":1e9223372036854775807}}`,
			"delivery-policy.window-seconds is outside the supported integer range",
		},
	} {
		_, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(tc.args))
		if err == nil {
			t.Fatalf("%s: expected an error", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: expected %q, got %q", tc.name, tc.want, err.Error())
		}
	}

	created, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(
		`{"app":"github","mode":"in-session","enable-notify":true,"delivery-policy":{"window-seconds":45,"dnd":{"start":"22:00","end":"08:00","tz":"Asia/Shanghai"}}}`,
	))
	if err != nil {
		t.Fatalf("expected a valid policy to be accepted, got %v", err)
	}
	record, ok := created.(model.Subscription)
	if !ok {
		t.Fatalf("expected a subscription record, got %T", created)
	}
	assertDeliveryPolicy(t, record.DeliveryPolicy, 45, "22:00", "08:00", "Asia/Shanghai")

	listed, err := tools.Call(ctx, session.ID, "amg_subscriptions", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("failed to list subscriptions: %v", err)
	}
	managed := listed.([]model.Subscription)
	if len(managed) != 1 || managed[0].ID != record.ID {
		t.Fatalf("expected the created subscription in the listing, got %+v", managed)
	}
	assertDeliveryPolicy(t, managed[0].DeliveryPolicy, 45, "22:00", "08:00", "Asia/Shanghai")

	integral, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(
		`{"app":"github","mode":"in-session","delivery-policy":{"window-seconds":1.0}}`,
	))
	if err != nil {
		t.Fatalf("an integral float window must be accepted, got %v", err)
	}
	if policy := integral.(model.Subscription).DeliveryPolicy; policy == nil || policy.WindowSeconds != 1 {
		t.Fatalf("expected the integral float to normalize to 1, got %+v", policy)
	}
}

// TestDeliveryPolicySchemaMatchesRuntime derives the published delivery-policy
// fields from the served tool schema and drives the same documents through the
// decoder, so the two surfaces cannot drift: every property the schema publishes
// is accepted, every key it hides is refused, and the quiet period's required set
// is the one the runtime enforces.
func TestDeliveryPolicySchemaMatchesRuntime(t *testing.T) {
	ctx := context.Background()
	tools, _, session := newToolEnv(t)
	schema := compileTool(t, Definitions(catalogFixture()), "amg_subscribe")
	properties := object(t, schemaOf(t, Definitions(catalogFixture()), "amg_subscribe")["properties"])
	policySchema := object(t, properties["delivery-policy"])
	policyProperties := object(t, policySchema["properties"])
	dndSchema := object(t, policyProperties["dnd"])
	dndProperties := object(t, dndSchema["properties"])

	// A sample for every published policy field; a new field without a sample
	// forces this consistency check to grow with the schema instead of skipping it.
	samples := map[string]string{
		"window-seconds": `30`,
		"dnd":            `{"start":"22:00","end":"08:00","tz":"UTC"}`,
	}
	if len(policyProperties) != len(samples) {
		t.Fatalf("schema publishes delivery-policy fields %v but the runtime samples cover %d", propertyKeys(policyProperties), len(samples))
	}
	for name, sample := range samples {
		if _, ok := policyProperties[name]; !ok {
			t.Fatalf("runtime accepts delivery-policy.%s but the schema does not publish it", name)
		}
		request := fmt.Sprintf(`{"app":"github","delivery-policy":{%q:%s}}`, name, sample)
		schema.accepts(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err != nil {
			t.Fatalf("the schema publishes delivery-policy.%s but the runtime refused %s: %v", name, request, err)
		}
	}

	dndSamples := map[string]string{
		"start": `"22:00"`,
		"end":   `"08:00"`,
		"tz":    `"UTC"`,
	}
	if len(dndProperties) != len(dndSamples) {
		t.Fatalf("schema publishes dnd fields %v but the runtime samples cover %d", propertyKeys(dndProperties), len(dndSamples))
	}
	for name, sample := range dndSamples {
		if _, ok := dndProperties[name]; !ok {
			t.Fatalf("runtime accepts delivery-policy.dnd.%s but the schema does not publish it", name)
		}
		// One field alone is incomplete: both surfaces state the required set.
		request := fmt.Sprintf(`{"app":"github","delivery-policy":{"dnd":{%q:%s}}}`, name, sample)
		schema.rejects(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err == nil {
			t.Fatalf("the schema requires the remaining dnd fields but the runtime accepted %s", request)
		}
	}

	// Keys the schema hides are refused by the decoder, not ignored.
	for _, request := range []string{
		`{"app":"github","delivery-policy":{"window-second":5}}`,
		`{"app":"github","delivery-policy":{"dnd":{"start":"22:00","end":"08:00","tz":"UTC","zone":"UTC"}}}`,
		`{"app":"github","delivery-policy":null}`,
	} {
		schema.rejects(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err == nil {
			t.Fatalf("the schema refuses %s but the runtime accepted it", request)
		}
	}

	// The published integer bounds are the runtime's bounds.
	for _, request := range []string{
		`{"app":"github","delivery-policy":{"window-seconds":-1}}`,
		`{"app":"github","delivery-policy":{"window-seconds":86401}}`,
	} {
		schema.rejects(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err == nil {
			t.Fatalf("the schema refuses %s but the runtime accepted it", request)
		}
	}
	zero := `{"app":"github","delivery-policy":{"window-seconds":0}}`
	schema.accepts(t, zero)
	if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(zero)); err != nil {
		t.Fatalf("zero must disable aggregation through both surfaces: %v", err)
	}

	// JSON Schema `integer` admits any number with a zero fractional part, so the
	// decoder must agree instead of imposing a narrower lexical rule.
	for _, request := range []string{
		`{"app":"github","delivery-policy":{"window-seconds":1.0}}`,
		`{"app":"github","delivery-policy":{"window-seconds":1e2}}`,
	} {
		schema.accepts(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err != nil {
			t.Fatalf("the schema accepts %s but the runtime refused it: %v", request, err)
		}
	}
	for _, request := range []string{
		`{"app":"github","delivery-policy":{"window-seconds":1.5}}`,
		`{"app":"github","delivery-policy":{"window-seconds":1.0000000000000001}}`,
		`{"app":"github","delivery-policy":{"window-seconds":1e-9999}}`,
		`{"app":"github","delivery-policy":{"window-seconds":1.0e-9223372036854775807}}`,
		`{"app":"github","delivery-policy":{"window-seconds":1e9223372036854775807}}`,
	} {
		schema.rejects(t, request)
		if _, err := tools.Call(ctx, session.ID, "amg_subscribe", json.RawMessage(request)); err == nil {
			t.Fatalf("the schema refuses %s but the runtime accepted it", request)
		}
	}
}

func propertyKeys(properties map[string]any) []string {
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
