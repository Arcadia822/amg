package api

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestEndpointGenerationFencesReconnectAndFinalization(t *testing.T) {
	base, svc, call, _ := newEndpointEnv(t)
	if _, err := svc.RegisterSession(context.Background(), model.Subscriber{ID: "same-omp", Harness: "omp"}); err != nil {
		t.Fatal(err)
	}
	a := openEndpoint(t, base, "same-omp", "same-omp")
	aGeneration := a.response.Header.Get("X-AMG-Endpoint-Generation")
	b := openEndpoint(t, base, "same-omp", "same-omp")
	bGeneration := b.response.Header.Get("X-AMG-Endpoint-Generation")
	if aGeneration == "" || bGeneration == "" || aGeneration == bGeneration {
		t.Fatal("attach generations missing or reused")
	}
	request := func(method, path, generation string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-AMG-Session-ID", "same-omp")
		req.Header.Set("X-AMG-Endpoint-Generation", generation)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		raw, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(raw)
	}
	for _, route := range []struct{ method, path string }{{"GET", "/api/v1/sessions/same-omp/endpoint"}, {"POST", "/api/v1/sessions/same-omp/end"}} {
		status, body := request(route.method, route.path, aGeneration)
		if status != http.StatusBadRequest || !strings.Contains(body, "generation is not current") {
			t.Fatalf("stale callback accepted: %d %s", status, body)
		}
	}
	if status, _ := request("POST", "/api/v1/sessions/same-omp/end", ""); status != http.StatusForbidden {
		t.Fatalf("unscoped session finalization accepted: %d", status)
	}
	if status, body := request("POST", "/api/v1/sessions/same-omp/end", bGeneration); status != http.StatusOK {
		t.Fatalf("current explicit finalization failed: %d %s", status, body)
	}
	if status, body := call("POST", "/api/v1/sessions", `{"id":"same-omp","harness":"omp"}`, ""); status != http.StatusBadRequest || !strings.Contains(body, "ended") {
		t.Fatalf("terminal session revived: %d %s", status, body)
	}
}
