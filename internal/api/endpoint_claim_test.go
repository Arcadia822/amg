package api

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func claimedEndpointRequest(t *testing.T, method, base, sessionID, suffix, claim, generation string) *http.Request {
	t.Helper()
	request, err := http.NewRequest(method, base+"/api/v1/sessions/"+sessionID+suffix, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-AMG-Session-ID", sessionID)
	request.Header.Set("X-AMG-Endpoint-Claim", claim)
	request.Header.Set("X-AMG-Endpoint-Generation", generation)
	return request
}

func openClaimedEndpoint(t *testing.T, base, sessionID, claim, generation string) *endpointSSE {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	request := claimedEndpointRequest(t, http.MethodGet, base, sessionID, "/endpoint", claim, generation).WithContext(ctx)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); _ = response.Body.Close() })
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("claimed attach refused: %d %s", response.StatusCode, body)
	}
	return &endpointSSE{response: response, reader: bufio.NewReader(response.Body), cancel: cancel}
}

func callClaimedEndpoint(t *testing.T, request *http.Request) (int, string) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(body)
}

func TestEndpointClaimFencesInitialResponseLossAndShutdown(t *testing.T) {
	base, svc, call, registry := newEndpointEnv(t)
	ctx := context.Background()
	const id = "initial-response-lost"
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: id}); err != nil {
		t.Fatal(err)
	}
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	lostRequest := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/"+id+"/endpoint", nil)
	lostRequest.Header.Set("X-AMG-Session-ID", id)
	lostRequest.Header.Set("X-AMG-Endpoint-Claim", "process-a")
	lost := &lostEndpointResponse{header: make(http.Header)}
	server.Handler().ServeHTTP(lost, lostRequest)
	if lost.writes != 1 || lost.header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("initial attach did not fail after committing its stream: %+v", lost)
	}
	fact, err := svc.SessionFact(ctx, id)
	if err != nil || fact.EndpointOnline || fact.Status == "ended" {
		t.Fatalf("failed initial response did not release its stream: %+v %v", fact, err)
	}

	b := openClaimedEndpoint(t, base, id, "process-b", "")
	b.awaitEvent(t, "ready")
	generation := b.response.Header.Get("X-AMG-Endpoint-Generation")
	if generation == "" {
		t.Fatal("replacement did not learn its generation")
	}
	for _, suffix := range []string{"/endpoint", "/end"} {
		method := http.MethodGet
		if suffix == "/end" {
			method = http.MethodPost
		}
		status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, method, base, id, suffix, "process-a", ""))
		if status != http.StatusBadRequest || !strings.Contains(body, "generation is not current") {
			t.Fatalf("unobserved stale ownership accepted for %s: %d %s", suffix, status, body)
		}
	}
	fact, err = svc.SessionFact(ctx, id)
	if err != nil || !fact.EndpointOnline || fact.Status == "ended" {
		t.Fatalf("stale retry or shutdown affected replacement: %+v %v", fact, err)
	}
	resumed := openClaimedEndpoint(t, base, id, "process-b", generation)
	b.expectEnd(t)
	resumed.awaitEvent(t, "ready")
	resumed.awaitEvent(t, "heartbeat")
	if resumed.response.Header.Get("X-AMG-Endpoint-Generation") != generation {
		t.Fatal("replacement could not retain ownership on reconnect")
	}
	status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodPost, base, id, "/end", "process-b", generation))
	if status != http.StatusOK {
		t.Fatalf("current process shutdown refused: %d %s", status, body)
	}
	resumed.expectEnd(t)
	if status, body := call("POST", "/api/v1/sessions", `{"id":"initial-response-lost"}`, ""); status != http.StatusBadRequest || !strings.Contains(body, "ended") {
		t.Fatalf("explicitly ended session revived: %d %s", status, body)
	}
	if status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodGet, base, id, "/endpoint", "process-b", generation)); status != http.StatusBadRequest || !strings.Contains(body, "ended") {
		t.Fatalf("ended ownership reattached: %d %s", status, body)
	}
}

func TestEndpointClaimRecoversAnUnobservedAcquisition(t *testing.T) {
	base, svc, _, registry := newEndpointEnv(t)
	const id = "recover-initial-response"
	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: id}); err != nil {
		t.Fatal(err)
	}
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/"+id+"/endpoint", nil)
	request.Header.Set("X-AMG-Session-ID", id)
	request.Header.Set("X-AMG-Endpoint-Claim", "recoverable-process")
	lost := &lostEndpointResponse{header: make(http.Header)}
	server.Handler().ServeHTTP(lost, request)
	if lost.writes != 1 || lost.header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("initial acquisition did not commit before loss: %+v", lost)
	}
	stream := openClaimedEndpoint(t, base, id, "recoverable-process", "")
	stream.awaitEvent(t, "ready")
	stream.awaitEvent(t, "heartbeat")
	if stream.response.Header.Get("X-AMG-Endpoint-Generation") != lost.header.Get("X-AMG-Endpoint-Generation") {
		t.Fatal("recovered claim became another acquisition")
	}
	status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodPost, base, id, "/end", "recoverable-process", ""))
	if status != http.StatusOK {
		t.Fatalf("current claim could not finalize without response generation: %d %s", status, body)
	}
	stream.expectEnd(t)
}

func TestEndpointInitialAttachRequiresOwnershipClaim(t *testing.T) {
	base, svc, _, _ := newEndpointEnv(t)
	const id = "unclaimed-process"
	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: id}); err != nil {
		t.Fatal(err)
	}
	status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodGet, base, id, "/endpoint", "", ""))
	if status != http.StatusBadRequest || !strings.Contains(body, "X-AMG-Endpoint-Claim") {
		t.Fatalf("unrecoverable initial attachment accepted: %d %s", status, body)
	}
	fact, err := svc.SessionFact(context.Background(), id)
	if err != nil || fact.EndpointOnline || fact.Status == "ended" {
		t.Fatalf("rejected attach changed session state: %+v %v", fact, err)
	}
}

func TestEndpointUnacquiredClaimFinalizesOnlyNeverOwnedSession(t *testing.T) {
	for _, owned := range []bool{false, true} {
		name := "never-owned"
		if owned {
			name = "replacement-owned"
		}
		t.Run(name, func(t *testing.T) {
			base, svc, call, _ := newEndpointEnv(t)
			const id = "registered-pi"
			if status, body := call(http.MethodPost, "/api/v1/sessions", `{"id":"registered-pi","harness":"pi"}`, ""); status != http.StatusOK {
				t.Fatalf("session registration failed: %d %s", status, body)
			}
			var replacement *endpointSSE
			if owned {
				replacement = openClaimedEndpoint(t, base, id, "process-b", "")
				replacement.awaitEvent(t, "ready")
			}
			status, body := callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodPost, base, id, "/end", "uncommitted-process-a", ""))
			want := http.StatusOK
			if owned {
				want = http.StatusBadRequest
			}
			if status != want {
				t.Fatalf("precommit shutdown returned %d, want %d: %s", status, want, body)
			}
			wantStatus := "ended"
			if owned {
				wantStatus = "active"
			}
			fact, err := svc.SessionFact(context.Background(), id)
			if err != nil || fact.Status != wantStatus || fact.EndpointOnline != owned {
				t.Fatalf("shutdown changed lifecycle incorrectly: %+v %v", fact, err)
			}
			if owned {
				replacement.awaitEvent(t, "heartbeat")
				generation := replacement.response.Header.Get("X-AMG-Endpoint-Generation")
				status, body = callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodPost, base, id, "/end", "process-b", generation))
				if status != http.StatusOK {
					t.Fatalf("current owner shutdown failed: %d %s", status, body)
				}
				replacement.expectEnd(t)
			}
			status, body = callClaimedEndpoint(t, claimedEndpointRequest(t, http.MethodPost, base, id, "/end", "uncommitted-process-a", ""))
			if status != http.StatusBadRequest || !strings.Contains(body, "ended") {
				t.Fatalf("ended session accepted pre-acquisition shutdown: %d %s", status, body)
			}
		})
	}
}
