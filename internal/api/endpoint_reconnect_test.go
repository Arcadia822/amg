package api

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

type lostEndpointResponse struct {
	header http.Header
	writes int
}

func (w *lostEndpointResponse) Header() http.Header { return w.header }
func (w *lostEndpointResponse) WriteHeader(int)     {}
func (w *lostEndpointResponse) Flush()              {}
func (w *lostEndpointResponse) Write([]byte) (int, error) {
	w.writes++
	return 0, io.ErrClosedPipe
}

func TestEndpointReconnectAfterCommittedResponseLoss(t *testing.T) {
	base, svc, _, registry := newEndpointEnv(t)
	ctx := context.Background()
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "response-lost"}); err != nil {
		t.Fatal(err)
	}
	original := openEndpoint(t, base, "response-lost", "response-lost")
	generation := original.response.Header.Get("X-AMG-Endpoint-Generation")
	if generation == "" {
		t.Fatal("initial attach did not return ownership")
	}
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/response-lost/endpoint", nil)
	request.Header.Set("X-AMG-Session-ID", "response-lost")
	request.Header.Set("X-AMG-Endpoint-Generation", generation)
	lost := &lostEndpointResponse{header: make(http.Header)}
	server.Handler().ServeHTTP(lost, request)
	if lost.writes != 1 || lost.header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("response did not fail at the committed stream write: %+v", lost)
	}
	original.expectEnd(t)
	fact, err := svc.SessionFact(ctx, "response-lost")
	if err != nil || fact.EndpointOnline || fact.Status == "ended" {
		t.Fatalf("lost response did not detach its committed stream: %+v %v", fact, err)
	}

	retryCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	retry, err := http.NewRequestWithContext(retryCtx, http.MethodGet, base+"/api/v1/sessions/response-lost/endpoint", nil)
	if err != nil {
		t.Fatal(err)
	}
	retry.Header.Set("X-AMG-Session-ID", "response-lost")
	retry.Header.Set("X-AMG-Endpoint-Generation", generation)
	response, err := http.DefaultClient.Do(retry)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("retry using the last received ownership was refused: %d %s", response.StatusCode, body)
	}
	if response.Header.Get("X-AMG-Endpoint-Generation") != generation {
		t.Fatal("reconnect changed process ownership")
	}
	stream := &endpointSSE{response: response, reader: bufio.NewReader(response.Body), cancel: cancel}
	stream.awaitEvent(t, "ready")
	stream.awaitEvent(t, "heartbeat")
	fact, err = svc.SessionFact(ctx, "response-lost")
	if err != nil || !fact.EndpointOnline {
		t.Fatalf("recovered stream is not reachable: %+v %v", fact, err)
	}
}
