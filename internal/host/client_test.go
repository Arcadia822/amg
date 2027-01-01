package host

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

type stubPluginRuntime struct{}

func (stubPluginRuntime) DeclaredRuntimes() []model.RuntimeSpec { return nil }
func (stubPluginRuntime) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	return spec
}
func (stubPluginRuntime) RuntimeStatus(_ context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	return spec
}
func (stubPluginRuntime) CreateRuntimeSession(_ context.Context, _ model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{SessionRef: "sess_1"}, nil
}
func (stubPluginRuntime) RuntimeRequestStatus(_ context.Context, _ model.RuntimeSpec, _ string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{SessionRef: "sess_1"}, nil
}

func TestClientSendsBearerTokenOnRegisterCommandsAndResults(t *testing.T) {
	const wantAuth = "Bearer amg_tok_runner_secret"

	var mu sync.Mutex
	seen := map[string]string{}
	resultReceived := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Method+" "+r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/hello":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":     "amg",
				"version":  "test",
				"protocol": fmt.Sprintf("%d", model.HostTransportVersion),
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/hosts/register":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(model.HostRegistrationResult{
				Version:    model.HostTransportVersion,
				Generation: 7,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/hosts/host_test/commands":
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			readyBytes, _ := json.Marshal(model.HostReady{Version: model.HostTransportVersion, Generation: 7})
			fmt.Fprintf(w, "event: ready\ndata: %s\n\n", readyBytes)
			rpcBytes, _ := json.Marshal(model.HostCommandFrame{
				Generation: 7,
				RPC: model.HostRPC{
					JSONRPC: "2.0",
					ID:      1,
					Method:  "runtime.status",
					Params:  json.RawMessage(`{"runtime_id":"rt-test"}`),
				},
			})
			fmt.Fprintf(w, "event: rpc\ndata: %s\n\n", rpcBytes)
			if flusher != nil {
				flusher.Flush()
			}
			select {
			case <-resultReceived:
			case <-r.Context().Done():
			}
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/hosts/host_test/results":
			w.WriteHeader(http.StatusOK)
			select {
			case resultReceived <- struct{}{}:
			default:
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		HubURL: srv.URL,
		HostID: "host_test",
		Token:  "  amg_tok_runner_secret  ",
		Bindings: map[string]Binding{
			"rt-test": {
				Spec:    model.RuntimeSpec{ID: "rt-test"},
				Runtime: stubPluginRuntime{},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- client.Run(ctx) }()

	select {
	case <-resultReceived:
		cancel()
	case <-ctx.Done():
		t.Fatal("timed out waiting for host result post")
	}
	<-done

	mu.Lock()
	defer mu.Unlock()
	for _, key := range []string{
		"POST /api/v1/hosts/register",
		"GET /api/v1/hosts/host_test/commands",
		"POST /api/v1/hosts/host_test/results",
	} {
		if got := seen[key]; got != wantAuth {
			t.Errorf("%s Authorization = %q, want %q", key, got, wantAuth)
		}
	}
	if got := seen["GET /api/v1/hello"]; got != "" {
		t.Errorf("GET /api/v1/hello unexpectedly sent Authorization = %q", got)
	}
}

func TestClientOmitsAuthHeaderWhenTokenEmpty(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/hosts/register" {
			gotAuth = r.Header.Get("Authorization")
			http.Error(w, "stop", http.StatusForbidden)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	client, err := NewClient(ClientOptions{
		HubURL:   srv.URL,
		HostID:   "host_noauth",
		Bindings: map[string]Binding{"rt-test": {Spec: model.RuntimeSpec{ID: "rt-test"}, Runtime: stubPluginRuntime{}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.register(context.Background())
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 refusal, got %v", err)
	}
	if gotAuth != "" {
		t.Errorf("Authorization = %q, want empty", gotAuth)
	}
}
