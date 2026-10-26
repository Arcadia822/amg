package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestWebhookInboundStaging drives POST /webhook through the real gateway: an
// unclaimed or non-JSON body is staged under the Unrecognized App with its
// failure reason and original bytes, a provider delivery identity dedupes the
// same delivery, identical bodies without one stay independent, the staged
// request is readable through the ordinary event reads, and nothing can turn
// staging into a session launch.
func TestWebhookInboundStaging(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("plugin registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dataDir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("gateway server: %v", err)
	}
	handler := server.Handler()

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_debug", Title: "Debug", Harness: "omp", Workspace: "/tmp/ws"}); err != nil {
		t.Fatalf("register debug session: %v", err)
	}
	access := model.WithAccessContext(ctx, model.AccessContext{SessionID: "sess_debug"})
	if _, err := svc.CreateSubscription(access, model.Subscription{
		App: "unrecognized", Mode: model.SubscriptionModeInSession, CreatedBySessionID: "sess_debug", Enabled: true,
	}); err != nil {
		t.Fatalf("subscribe the debug session to staging: %v", err)
	}

	post := func(t *testing.T, body string, headers map[string]string) model.Event {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/webhook", strings.NewReader(body))
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var event model.Event
		if err := json.Unmarshal(rec.Body.Bytes(), &event); err != nil {
			t.Fatalf("decode staged event: %v", err)
		}
		return event
	}

	// A. An unclaimed JSON payload is staged with its failure reason and its
	// bytes, and the auth material a caller sends is not persisted.
	unclaimed := post(t, `{"hello":"world","big":9007199254740993}`, map[string]string{
		"Content-Type":    "application/json",
		"Authorization":   "Bearer super-secret",
		"X-Api-Key":       "key-material",
		"X-Delivery-Gate": "kept-source-metadata",
	})
	if unclaimed.AppID != plugin.UnrecognizedAppID || unclaimed.Type != plugin.UnrecognizedEventType {
		t.Fatalf("expected the payload staged under unrecognized, got %+v", unclaimed)
	}
	if unclaimed.Source.Verified {
		t.Fatal("a staged request must stay unverified")
	}
	var env plugin.UnrecognizedEnvelope
	if err := json.Unmarshal(unclaimed.Data, &env); err != nil {
		t.Fatalf("decode staged envelope: %v", err)
	}
	if env.Reason != plugin.UnrecognizedReasonNoPluginClaimed {
		t.Fatalf("expected reason %q, got %q", plugin.UnrecognizedReasonNoPluginClaimed, env.Reason)
	}
	if env.PayloadEncoding != "json" || string(env.Payload) != `{"hello":"world","big":9007199254740993}` {
		t.Fatalf("expected the JSON body preserved verbatim, got %q %s", env.PayloadEncoding, env.Payload)
	}
	if env.ContentType != "application/json" {
		t.Fatalf("expected the content type preserved, got %q", env.ContentType)
	}
	for name := range unclaimed.Source.Headers {
		lower := strings.ToLower(name)
		if strings.Contains(lower, "authorization") || strings.Contains(lower, "api-key") {
			t.Fatalf("credential header %q must never be persisted", name)
		}
	}
	if unclaimed.Source.Headers["X-Delivery-Gate"] != "kept-source-metadata" {
		t.Fatalf("expected non-credential source metadata kept, got %+v", unclaimed.Source.Headers)
	}

	// B. A non-JSON body is staged instead of rejected: opaque bytes stay
	// inspectable rather than turning into an HTTP error.
	plain := post(t, "not json at all", map[string]string{"Content-Type": "text/plain"})
	if err := json.Unmarshal(plain.Data, &env); err != nil {
		t.Fatalf("decode text staged envelope: %v", err)
	}
	if env.PayloadEncoding != "text" || string(env.Payload) != `"not json at all"` {
		t.Fatalf("expected the text body preserved, got %q %s", env.PayloadEncoding, env.Payload)
	}

	// C. The staged request is readable through the ordinary event reads at the
	// address the debug session subscribed.
	page, err := svc.Events(access, "sess_debug", plugin.UnrecognizedAppID, "", 10)
	if err != nil {
		t.Fatalf("read staged events: %v", err)
	}
	found := map[string]bool{}
	for _, row := range page.Events {
		found[row.ID] = true
	}
	if !found[unclaimed.ID] || !found[plain.ID] {
		t.Fatalf("expected both staged events delivered to the in-session subscriber, got %+v", page.Events)
	}
	detail, err := svc.Detail(access, "sess_debug", unclaimed.ID, false)
	if err != nil {
		t.Fatalf("open staged event detail: %v", err)
	}
	if detail.Event.AppID != plugin.UnrecognizedAppID || detail.Event.Source.Verified {
		t.Fatalf("unexpected staged detail: %+v", detail.Event)
	}

	// D. Identical bodies without a delivery identity are independent records.
	first := post(t, `{"same":true}`, nil)
	second := post(t, `{"same":true}`, nil)
	if first.ID == second.ID {
		t.Fatalf("identical bodies without a delivery identity must stay independent, got %s", first.ID)
	}

	// E. A real provider delivery identity dedupes the same delivery.
	withID := func() model.Event {
		return post(t, `{"same":true}`, map[string]string{"X-Delivery-Id": "delivery-42"})
	}
	dedupedA, dedupedB := withID(), withID()
	if dedupedA.ID == "" || dedupedA.ID != dedupedB.ID {
		t.Fatalf("the same delivery identity must dedupe to one staged event, got %s vs %s", dedupedA.ID, dedupedB.ID)
	}
	if dedupedA.DedupKey == "" {
		t.Fatal("expected the delivery-scoped dedup key recorded")
	}

	// F. Staging can never launch a session.
	if _, err := svc.CreateSubscription(access, model.Subscription{
		App:                plugin.UnrecognizedAppID,
		Mode:               model.SubscriptionModeNewSession,
		CreatedBySessionID: "sess_debug",
		NewSessionSetup:    &model.NewSessionSetup{Runtime: "r1", Instruction: "wake up for an untrusted payload"},
		Enabled:            true,
	}); err == nil {
		t.Fatal("expected a new-session subscription on staging to be refused")
	}
	trigs, err := svc.Triggers(ctx, "sess_debug")
	if err != nil {
		t.Fatalf("read triggers: %v", err)
	}
	if len(trigs) != 0 {
		t.Fatalf("expected no trigger from staged requests, got %+v", trigs)
	}
}
