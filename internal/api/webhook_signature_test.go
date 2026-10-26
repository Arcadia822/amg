package api

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// inboundSecret is the owned signing secret these tests use. Every rejection is
// scanned for it: a failure response must never echo the secret or the body.
const inboundSecret = "owned-signing-secret-8f2"

type signatureEnv struct {
	server *Server
	http   *httptest.Server
	svc    *core.Service
	reg    *plugin.Registry
}

func newSignatureEnv(t *testing.T) *signatureEnv {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	vault, err := core.OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open vault: %v", err)
	}
	t.Cleanup(func() { _ = vault.Close() })
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir, Vault: vault})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	runtimes := &stubRuntimes{specs: []model.RuntimeSpec{{
		ID: "sig-runtime", Name: "Signature Test Runtime", Harnesses: []string{"omp"}, Enabled: true, Online: true,
	}}}
	svc, err := core.New(ctx, core.Options{DataDir: dataDir, Catalog: reg, Vault: vault, Runtimes: runtimes})
	if err != nil {
		t.Fatalf("new core service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server, err := New(svc, reg)
	if err != nil {
		t.Fatalf("new api server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return &signatureEnv{server: server, http: ts, svc: svc, reg: reg}
}

// storeSecret writes one declared credential the way an operator does: through the
// management boundary, never as a plaintext manifest value.
func (e *signatureEnv) storeSecret(t *testing.T, app, name, value string) {
	t.Helper()
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
	if _, err := e.reg.PutVaultValue(ctx, app, name, value, 0); err != nil {
		t.Fatalf("store %s/%s: %v", app, name, err)
	}
}

func (e *signatureEnv) post(t *testing.T, body []byte, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, e.http.URL+"/webhook", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.http.Client().Do(req)
	if err != nil {
		t.Fatalf("post webhook: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, buf.Bytes()
}

func signSHA256Prefixed(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func signSHA256Hex(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func githubPullPayload() []byte {
	return []byte(`{"action":"opened","pull_request":{"number":7,"title":"Signature check","state":"open","head":{"sha":"0f1e2d3","ref":"fac-35"},"base":{"ref":"main"},"user":{"login":"arcadia"}},"repository":{"full_name":"Arcadia822/amg"},"sender":{"login":"arcadia"}}`)
}

func githubSignedHeaders(delivery, signature string) map[string]string {
	return map[string]string{
		"X-GitHub-Event":      "pull_request",
		"X-GitHub-Delivery":   delivery,
		"X-Hub-Signature-256": signature,
	}
}

// TestWebhookSignedGitHubEventIsVerifiedAndStored proves the inbound boundary
// verifies the raw bytes before anything runs, records the result truthfully and
// keeps the signature material out of the stored event.
func TestWebhookSignedGitHubEventIsVerifiedAndStored(t *testing.T) {
	env := newSignatureEnv(t)
	env.storeSecret(t, "github", "webhook_secret", inboundSecret)
	reader, err := env.svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_sig_reader", Title: "Reader"})
	if err != nil {
		t.Fatalf("register reader: %v", err)
	}
	if _, err := env.svc.CreateSubscription(context.Background(), model.Subscription{
		Mode: model.SubscriptionModeInSession, CreatedBySessionID: reader.ID, App: "github",
		Enabled: true, Filters: []model.Condition{},
	}); err != nil {
		t.Fatalf("subscribe reader: %v", err)
	}

	body := githubPullPayload()
	status, raw := env.post(t, body, githubSignedHeaders("delivery-signed", signSHA256Prefixed(inboundSecret, body)))
	if status != http.StatusOK {
		t.Fatalf("signed webhook rejected with HTTP %d: %s", status, raw)
	}
	var event model.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("decode event: %v (%s)", err, raw)
	}
	if event.AppID != "github" || event.Type != "pull_request.opened" {
		t.Fatalf("event = %q/%q", event.AppID, event.Type)
	}
	if !event.Source.Verified {
		t.Fatal("a signature that matched the raw body must mark the source verified")
	}
	for name := range event.Source.Headers {
		if strings.Contains(strings.ToLower(name), "signature") {
			t.Fatalf("signature material reached persistence via header %q", name)
		}
	}
	page, err := env.svc.Events(context.Background(), reader.ID, "github", "", 10)
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != event.ID {
		t.Fatalf("the verified event must be stored and readable, got %+v (err %v)", page.Events, err)
	}
}

// TestWebhookSignedLinearEventUsesItsDeclaredFraming proves each declaration's scheme
// is what runs: Linear signs bare hex, so the same body must not verify under the
// GitHub framing.
func TestWebhookSignedLinearEventUsesItsDeclaredFraming(t *testing.T) {
	env := newSignatureEnv(t)
	env.storeSecret(t, "linear", "webhook_secret", inboundSecret)

	body := []byte(`{"action":"create","type":"Issue","data":{"id":"issue-1","identifier":"FAC-35","title":"Signature","priority":2,"state":{"name":"In Progress","type":"started"},"team":{"key":"FAC"}}}`)
	headers := map[string]string{
		"Linear-Event":    "Issue",
		"Linear-Delivery": "lin-delivery-1",
	}
	headers["Linear-Signature"] = signSHA256Hex(inboundSecret, body)
	status, raw := env.post(t, body, headers)
	if status != http.StatusOK {
		t.Fatalf("signed linear webhook rejected with HTTP %d: %s", status, raw)
	}
	var event model.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	if event.AppID != "linear" || !event.Source.Verified {
		t.Fatalf("linear event = %q verified=%v", event.AppID, event.Source.Verified)
	}

	// The GitHub framing is not Linear's declared scheme and must be refused.
	headers["Linear-Signature"] = signSHA256Prefixed(inboundSecret, body)
	status, raw = env.post(t, body, headers)
	if status != http.StatusUnauthorized {
		t.Fatalf("a scheme outside the declaration must be rejected, got HTTP %d: %s", status, raw)
	}
	if !strings.Contains(string(raw), "unsupported scheme") {
		t.Fatalf("the rejection must name the failure class: %s", raw)
	}
}

// TestWebhookSignatureRejectionsAreReadableAndStoreNothing covers the failure classes
// of the inbound boundary: a mismatched digest, a missing secret, a missing signature
// on a request that claims a signed source, and a scheme outside the declaration.
// Every failure response stays free of the body and the secret, and no rejected
// request is stored.
func TestWebhookSignatureRejectionsAreReadableAndStoreNothing(t *testing.T) {
	body := githubPullPayload()
	cases := []struct {
		name    string
		store   bool
		headers map[string]string
		want    string
	}{
		{
			name:    "bad signature",
			store:   true,
			headers: githubSignedHeaders("delivery-bad", signSHA256Prefixed("not-the-secret", body)),
			want:    "bad signature",
		},
		{
			name:    "missing secret",
			store:   false,
			headers: githubSignedHeaders("delivery-no-secret", signSHA256Prefixed(inboundSecret, body)),
			want:    "missing secret",
		},
		{
			name:    "missing signature",
			store:   true,
			headers: map[string]string{"X-GitHub-Event": "pull_request", "X-GitHub-Delivery": "delivery-unsigned"},
			want:    "missing signature",
		},
		{
			name:    "scheme mismatch",
			store:   true,
			headers: githubSignedHeaders("delivery-scheme", "sha1=deadbeef"),
			want:    "unsupported scheme",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newSignatureEnv(t)
			if tc.store {
				env.storeSecret(t, "github", "webhook_secret", inboundSecret)
			}
			reader, err := env.svc.RegisterSession(context.Background(), model.Subscriber{ID: "sess_reject_reader", Title: "Reader"})
			if err != nil {
				t.Fatalf("register reader: %v", err)
			}
			if _, err := env.svc.CreateSubscription(context.Background(), model.Subscription{
				Mode: model.SubscriptionModeInSession, CreatedBySessionID: reader.ID, App: "github",
				Enabled: true, Filters: []model.Condition{},
			}); err != nil {
				t.Fatalf("subscribe reader: %v", err)
			}

			status, raw := env.post(t, body, tc.headers)
			if status != http.StatusUnauthorized {
				t.Fatalf("HTTP %d, want 401: %s", status, raw)
			}
			if !strings.Contains(string(raw), tc.want) {
				t.Fatalf("rejection must name %q: %s", tc.want, raw)
			}
			if strings.Contains(string(raw), inboundSecret) {
				t.Fatalf("the rejection echoed the secret: %s", raw)
			}
			if strings.Contains(string(raw), "Signature check") || strings.Contains(string(raw), "Arcadia822/amg") {
				t.Fatalf("the rejection echoed the request body: %s", raw)
			}
			page, err := env.svc.Events(context.Background(), reader.ID, "github", "", 10)
			if err != nil {
				t.Fatalf("read events: %v", err)
			}
			if len(page.Events) != 0 {
				t.Fatalf("a rejected request must store nothing, got %+v", page.Events)
			}
		})
	}
}

// TestWebhookVerifiesBeforeParsing proves the ordering the issue requires: the raw
// bytes are verified before any parse, so an unparseable body signed with the wrong
// secret fails as a signature, not as JSON.
func TestWebhookVerifiesBeforeParsing(t *testing.T) {
	env := newSignatureEnv(t)
	env.storeSecret(t, "github", "webhook_secret", inboundSecret)

	body := []byte("this is not json")
	status, raw := env.post(t, body, githubSignedHeaders("delivery-garbage", signSHA256Prefixed("wrong", body)))
	if status != http.StatusUnauthorized || !strings.Contains(string(raw), "bad signature") {
		t.Fatalf("signature verification must precede parsing, got HTTP %d: %s", status, raw)
	}
}

// TestWebhookOnlyVerifiedEventsLaunchSessions covers the delivery rule end to end: a
// signed event inside a new-session subscription creates its trigger, while an
// unverified event for the same owner creates none.
func TestWebhookOnlyVerifiedEventsLaunchSessions(t *testing.T) {
	env := newSignatureEnv(t)
	ctx := context.Background()
	env.storeSecret(t, "github", "webhook_secret", inboundSecret)

	agentID := "agent_webhook_signature"
	if err := env.svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{
		Harness: "omp", Workspace: "/tmp/sig-ws",
	}); err != nil {
		t.Fatalf("put agent: %v", err)
	}
	sub, err := env.svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeNewSession, App: "github", OwnerID: agentID, Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: "sig-runtime", Harness: "omp", Workspace: "/tmp/sig-ws", Instruction: "handle it"},
	})
	if err != nil {
		t.Fatalf("create subscription: %v", err)
	}

	// A payload no declared rule signs is unclaimed, so the cutover stages it under
	// the Unrecognized App: it may be stored, but the staging App declares in-session
	// delivery only, so an unverified inbound request can never launch a session.
	if _, err := env.svc.CreateSubscription(ctx, model.Subscription{
		Mode: model.SubscriptionModeNewSession, App: plugin.UnrecognizedAppID, OwnerID: agentID, Enabled: true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: "sig-runtime", Harness: "omp", Workspace: "/tmp/sig-ws", Instruction: "handle it"},
	}); err == nil {
		t.Fatal("the staging App must not accept a new-session subscription")
	}
	status, raw := env.post(t, []byte(`{"hello":"unverified"}`), map[string]string{"X-Custom-Source": "probe"})
	if status != http.StatusOK {
		t.Fatalf("unverified inbound request rejected with HTTP %d: %s", status, raw)
	}
	var genericEvent model.Event
	if err := json.Unmarshal(raw, &genericEvent); err != nil {
		t.Fatalf("decode staged event: %v", err)
	}
	if genericEvent.AppID != plugin.UnrecognizedAppID {
		t.Fatalf("an unclaimed body must be staged, got app %q", genericEvent.AppID)
	}
	if genericEvent.Source.Verified {
		t.Fatal("a payload no declared rule signed must stay unverified")
	}

	body := githubPullPayload()
	status, raw = env.post(t, body, githubSignedHeaders("delivery-launch", signSHA256Prefixed(inboundSecret, body)))
	if status != http.StatusOK {
		t.Fatalf("signed webhook rejected with HTTP %d: %s", status, raw)
	}
	var signed model.Event
	if err := json.Unmarshal(raw, &signed); err != nil {
		t.Fatalf("decode signed event: %v", err)
	}

	trgs, err := env.svc.Triggers(ctx, agentID)
	if err != nil || len(trgs) != 1 {
		t.Fatalf("exactly the verified event must launch, got %+v (err %v)", trgs, err)
	}
	if trgs[0].SubscriptionID != sub.ID || trgs[0].EventID != signed.ID {
		t.Fatalf("the trigger must name the verified subscription and event, got %+v", trgs[0])
	}
	if genericEvent.ID == signed.ID {
		t.Fatal("test bug: the staged and the signed delivery must differ")
	}
}
