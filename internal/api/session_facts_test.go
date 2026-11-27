package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// sessionFactEnvelope is the published answer shape of amg_session_facts: one
// session, always the caller's own.
type sessionFactEnvelope struct {
	Session struct {
		ID                  string     `json:"id"`
		Kind                string     `json:"kind"`
		OwnerID             string     `json:"owner_id"`
		Status              string     `json:"status"`
		EndpointOnline      bool       `json:"endpoint_online"`
		LeaseExpiresAt      *time.Time `json:"lease_expires_at"`
		RegisteredAt        time.Time  `json:"registered_at"`
		ActiveSubscriptions int        `json:"active_subscriptions"`
	} `json:"session"`
}

// callSessionFacts runs the tool as one session and decodes the answer.
func callSessionFacts(t *testing.T, call func(method, path, body, sessionHeader string) (int, string), sessionID string) sessionFactEnvelope {
	t.Helper()
	status, payload := call(http.MethodPost, "/api/v1/tools/amg_session_facts", `{}`, sessionID)
	if status != http.StatusOK {
		t.Fatalf("amg_session_facts failed: HTTP %d %s", status, payload)
	}
	var envelope sessionFactEnvelope
	if err := json.Unmarshal([]byte(payload), &envelope); err != nil {
		t.Fatalf("amg_session_facts must answer JSON: %v (%s)", err, payload)
	}
	return envelope
}

// TestSessionFactsToolReportsTheCallersOwnIdentity proves the onboarding probe
// has an authenticated source: it names the caller's own session, its stable
// owner, its lifecycle status and whether the endpoint is a usable delivery path
// (online and inside its lease), and it can never be pointed at another session.
func TestSessionFactsToolReportsTheCallersOwnIdentity(t *testing.T) {
	ctx := context.Background()
	_, svc, call, _ := newEndpointEnv(t)

	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_facts", Title: "Facts", OwnerID: "owner-hornet", Harness: "omp", Workspace: "/home/hornet",
	}); err != nil {
		t.Fatalf("failed to register the session: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_facts_other", Title: "Other", OwnerID: "owner-other", Harness: "omp", Workspace: "/home/other",
	}); err != nil {
		t.Fatalf("failed to register the other session: %v", err)
	}

	offline := callSessionFacts(t, call, "sess_facts")
	if offline.Session.ID != "sess_facts" || offline.Session.OwnerID != "owner-hornet" || offline.Session.Status != "active" {
		t.Fatalf("the fact must name the caller's own identity, got %+v", offline.Session)
	}
	if offline.Session.EndpointOnline || offline.Session.LeaseExpiresAt != nil {
		t.Fatalf("a session without an endpoint must report none, got %+v", offline.Session)
	}

	stream, err := svc.AttachEndpoint(ctx, "sess_facts")
	if err != nil {
		t.Fatalf("failed to attach the endpoint: %v", err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, stream) })
	online := callSessionFacts(t, call, "sess_facts")
	if !online.Session.EndpointOnline {
		t.Fatalf("an attached endpoint must be reported online, got %+v", online.Session)
	}
	if online.Session.LeaseExpiresAt == nil || !online.Session.LeaseExpiresAt.After(time.Now().UTC()) {
		t.Fatalf("an online endpoint must carry its lease expiry, got %+v", online.Session)
	}

	// The tool takes no argument, so another session cannot be the subject.
	status, payload := call(http.MethodPost, "/api/v1/tools/amg_session_facts", `{"session_id":"sess_facts_other"}`, "sess_facts")
	if status == http.StatusOK || !strings.Contains(payload, "unknown argument") {
		t.Fatalf("the tool must not accept another session id, got HTTP %d: %s", status, payload)
	}
	other := callSessionFacts(t, call, "sess_facts_other")
	if other.Session.ID != "sess_facts_other" || other.Session.OwnerID != "owner-other" {
		t.Fatalf("each caller only ever sees itself, got %+v", other.Session)
	}

	if err := svc.EndSession(ctx, "sess_facts"); err != nil {
		t.Fatalf("failed to end the session: %v", err)
	}
	ended := callSessionFacts(t, call, "sess_facts")
	if ended.Session.Status != "ended" || ended.Session.EndpointOnline {
		t.Fatalf("an ended session must report ended with no endpoint, got %+v", ended.Session)
	}
}

func TestSessionFactsTracksActiveSubscriptions(t *testing.T) {
	ctx := context.Background()
	baseURL, svc, call, _ := newEndpointEnv(t)

	if _, err := svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_sub_facts", Title: "Subs", OwnerID: "owner-sub", Harness: "agy", Workspace: "/tmp/ws",
	}); err != nil {
		t.Fatalf("register session: %v", err)
	}

	initial := callSessionFacts(t, call, "sess_sub_facts")
	if initial.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected 0 active subscriptions initially, got %d", initial.Session.ActiveSubscriptions)
	}

	status, inboxBody := call(http.MethodPost, "/api/v1/tools/amg_inbox_create", `{"name":"facts-inbox"}`, "sess_sub_facts")
	if status != http.StatusOK {
		t.Fatalf("amg_inbox_create failed: HTTP %d %s", status, inboxBody)
	}
	var inboxResp struct {
		Inbox struct {
			ID      string `json:"id"`
			Channel string `json:"channel"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal([]byte(inboxBody), &inboxResp); err != nil {
		t.Fatalf("decode inbox response: %v", err)
	}

	subReq, err := http.NewRequest(
		http.MethodPost,
		baseURL+"/api/v1/tools/amg_subscribe",
		strings.NewReader(`{"app":"inbox","mode":"in-session","channel":"`+inboxResp.Inbox.Channel+`"}`),
	)
	if err != nil {
		t.Fatalf("build subscribe request: %v", err)
	}
	subReq.Header.Set("X-AMG-Session-ID", "sess_sub_facts")
	subReq.Header.Set("Authorization", "Bearer "+inboxResp.Token)
	subResp, err := http.DefaultClient.Do(subReq)
	if err != nil {
		t.Fatalf("amg_subscribe failed: %v", err)
	}
	defer subResp.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(subResp.Body).Decode(&created); err != nil {
		t.Fatalf("decode subscribe response: %v", err)
	}
	if subResp.StatusCode != http.StatusOK || created.ID == "" {
		t.Fatalf("expected active subscription id, status=%d id=%q", subResp.StatusCode, created.ID)
	}

	withSub := callSessionFacts(t, call, "sess_sub_facts")
	if withSub.Session.ActiveSubscriptions != 1 {
		t.Fatalf("expected 1 active subscription after subscribe, got %d", withSub.Session.ActiveSubscriptions)
	}

	status, unsubBody := call(http.MethodPost, "/api/v1/tools/amg_unsubscribe", `{"subscription_id":"`+created.ID+`"}`, "sess_sub_facts")
	if status != http.StatusOK {
		t.Fatalf("amg_unsubscribe failed: HTTP %d %s", status, unsubBody)
	}

	afterUnsub := callSessionFacts(t, call, "sess_sub_facts")
	if afterUnsub.Session.ActiveSubscriptions != 0 {
		t.Fatalf("expected 0 active subscriptions after unsubscribe, got %d", afterUnsub.Session.ActiveSubscriptions)
	}
}
