package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/host"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
)

// fakeRuntime is one local runtime backend the host client exports to a Hub. It
// answers a creation with a fixed receipt and records the requests it was asked
// about, so the test can prove a reconnection only queries the original request and
// never re-issues a creation.
type fakeRuntime struct {
	mu      sync.Mutex
	specs   []model.RuntimeSpec
	creates []model.RuntimeCreateRequest
	queries []string
	receipt model.RuntimeCreateResult
}

func (f *fakeRuntime) DeclaredRuntimes() []model.RuntimeSpec { return f.specs }

func (f *fakeRuntime) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	spec.Online = true
	spec.Enabled = true
	return spec
}

func (f *fakeRuntime) RuntimeStatus(_ context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	spec.Online = true
	spec.Enabled = true
	return spec
}

func (f *fakeRuntime) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates = append(f.creates, req)
	return f.receipt, nil
}

func (f *fakeRuntime) RuntimeRequestStatus(_ context.Context, _ model.RuntimeSpec, requestID string) (model.RuntimeCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, requestID)
	return f.receipt, nil
}

func (f *fakeRuntime) createCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.creates)
}

func (f *fakeRuntime) queryCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queries)
}

const (
	testRuntimeID = "rev_target"
	testHostID    = "host_remote"
)

// hostFixture wires one live Hub server around a single exported runtime and owns the
// lifecycle of the host client, so a test can start and stop the host process's stream
// against the same Hub.
type hostFixture struct {
	t       *testing.T
	dir     *runtime.Directory
	svc     *core.Service
	reg     *plugin.Registry
	server  *httptest.Server
	backend *fakeRuntime

	mu     sync.Mutex
	cancel context.CancelFunc
}

func newHostFixture(t *testing.T) *hostFixture {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()

	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("plugin registry: %v", err)
	}
	dir, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir, ProbeInterval: 50 * time.Millisecond})
	if err != nil {
		_ = reg.Close()
		t.Fatalf("runtime directory: %v", err)
	}
	reg.SetRuntimeOwner(dir)
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         reg,
		AppAuthorizer:   reg,
		MessageComposer: reg,
		Runtimes:        dir,
	})
	if err != nil {
		_ = dir.Close()
		_ = reg.Close()
		t.Fatalf("core service: %v", err)
	}
	server, err := New(svc, reg, WithHostDirectory(dir))
	if err != nil {
		_ = svc.Close()
		_ = dir.Close()
		_ = reg.Close()
		t.Fatalf("api server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())

	f := &hostFixture{
		t:      t,
		dir:    dir,
		svc:    svc,
		reg:    reg,
		server: ts,
		backend: &fakeRuntime{
			specs:   []model.RuntimeSpec{{ID: testRuntimeID, Name: "Reverse Target", Enabled: true}},
			receipt: model.RuntimeCreateResult{Status: model.RuntimeStatusCreated, SessionRef: "sess_rev_1", Entry: json.RawMessage(`{"kind":"url","url":"https://example.com/sess_rev_1"}`)},
		},
	}
	t.Cleanup(func() {
		f.stopHost()
		ts.Close()
		_ = svc.Close()
		_ = dir.Close()
		_ = reg.Close()
	})
	return f
}

// startHost launches the real outbound host client against the Hub. Each call starts a
// fresh client with its own context, so cancelling that context closes the host's SSE
// stream the way a network drop would.
func (f *hostFixture) startHost() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancel != nil {
		f.t.Fatal("startHost called while a host is already running")
	}
	client, err := host.NewClient(host.ClientOptions{
		HubURL: f.server.URL,
		HostID: testHostID,
		Bindings: map[string]host.Binding{
			testRuntimeID: {Spec: f.backend.specs[0], Runtime: f.backend},
		},
	})
	if err != nil {
		f.t.Fatalf("host client: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	go func() { _ = client.Run(ctx) }()
}

// stopHost ends the running host's stream, standing in for the host going offline.
func (f *hostFixture) stopHost() {
	f.mu.Lock()
	cancel := f.cancel
	f.cancel = nil
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// waitOnline polls the directory until the exported runtime resolves online, proving the
// host completed registration, opened its command stream, and answered a status probe.
func (f *hostFixture) waitOnline(want string) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if spec, ok := f.dir.Runtime(want); ok && spec.Online {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	f.t.Fatalf("runtime %q never came online through the directory", want)
}

// waitOffline polls until the exported runtime stops resolving online, proving the Hub
// observed the host's stream ending.
func (f *hostFixture) waitOffline(want string) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := f.dir.Runtime(want); !ok {
			return
		} else if !specOnline(f, want) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	f.t.Fatalf("runtime %q never went offline after the host stream ended", want)
}

func specOnline(f *hostFixture, id string) bool {
	spec, ok := f.dir.Runtime(id)
	return ok && spec.Online
}

func TestHostTransportRoundTripAndQuery(t *testing.T) {
	f := newHostFixture(t)
	f.startHost()
	f.waitOnline(testRuntimeID)

	// A creation travels Hub -> SSE command -> host -> POST result -> Hub, and the
	// caller gets the receipt the runtime's own plugin produced.
	result, err := f.dir.CreateRuntimeSession(context.Background(), model.RuntimeCreateRequest{
		RequestID:   "rtreq_1",
		TriggerID:   "trg_1",
		Runtime:     testRuntimeID,
		Harness:     "omp",
		Workspace:   "/tmp/ws",
		Instruction: "do the thing",
		GatewayURL:  "http://hub.invalid",
	})
	if err != nil {
		t.Fatalf("create session over the host transport: %v", err)
	}
	if result.Status != model.RuntimeStatusCreated || result.SessionRef != "sess_rev_1" {
		t.Fatalf("expected the runtime's own receipt, got %+v", result)
	}
	if got := f.backend.createCount(); got != 1 {
		t.Fatalf("expected exactly one creation delivered to the runtime, got %d", got)
	}

	// A status query over the same transport resolves the original request without
	// re-issuing a creation.
	if _, err := f.dir.RuntimeRequestStatus(context.Background(), testRuntimeID, "rtreq_1"); err != nil {
		t.Fatalf("request status over the host transport: %v", err)
	}
	if f.backend.queryCount() != 1 || f.backend.createCount() != 1 {
		t.Fatalf("a status query must never create: queries=%d creates=%d", f.backend.queryCount(), f.backend.createCount())
	}
}

func TestHostDisconnectQueriesOriginalWithoutResend(t *testing.T) {
	f := newHostFixture(t)
	f.startHost()
	f.waitOnline(testRuntimeID)

	// Deliver one creation while the host is live.
	if _, err := f.dir.CreateRuntimeSession(context.Background(), model.RuntimeCreateRequest{RequestID: "rtreq_1", Runtime: testRuntimeID}); err != nil {
		t.Fatalf("create session while live: %v", err)
	}
	if got := f.backend.createCount(); got != 1 {
		t.Fatalf("expected one live creation, got %d", got)
	}

	// The host goes offline: its stream closes and the Hub keeps an offline tombstone.
	f.stopHost()
	f.waitOffline(testRuntimeID)

	// A creation against the offline host is refused before send, never queued or
	// silently retried.
	_, err := f.dir.CreateRuntimeSession(context.Background(), model.RuntimeCreateRequest{RequestID: "rtreq_2", Runtime: testRuntimeID})
	var delivery model.RuntimeDeliveryError
	if !errors.As(err, &delivery) || delivery.Dispatched {
		t.Fatalf("expected a refused-before-send delivery error, got %v", err)
	}
	if got := f.backend.createCount(); got != 1 {
		t.Fatalf("an offline host must not receive a second creation, got %d", got)
	}

	// The host reconnects. Reconciliation asks only about the original request id and
	// never re-issues a creation.
	f.startHost()
	f.waitOnline(testRuntimeID)
	if _, err := f.dir.RuntimeRequestStatus(context.Background(), testRuntimeID, "rtreq_1"); err != nil {
		t.Fatalf("request status after reconnect: %v", err)
	}
	if got := f.backend.queryCount(); got != 1 {
		t.Fatalf("expected one original-request query after reconnect, got %d", got)
	}
	if got := f.backend.createCount(); got != 1 {
		t.Fatalf("reconnect reconciliation must never create again, got %d creations", got)
	}
}

func TestHostRuntimeConflictRejected(t *testing.T) {
	f := newHostFixture(t)
	f.startHost()
	f.waitOnline(testRuntimeID)

	// A second host declaring the same runtime id is refused the whole registration.
	_, err := f.dir.Register(context.Background(), model.HostRegistration{
		Version:  model.HostTransportVersion,
		HostID:   "host_rival",
		Runtimes: []model.RuntimeSpec{{ID: testRuntimeID, Name: "Rival", Enabled: true}},
	})
	if !errors.Is(err, runtime.ErrRuntimeConflict) {
		t.Fatalf("expected a runtime conflict for the rival host, got %v", err)
	}

	// Ownership stays with the original owner after the rejected claim.
	spec, ok := f.dir.Runtime(testRuntimeID)
	if !ok {
		t.Fatal("the original owner must keep the runtime after a rival is refused")
	}
	if spec.PluginID == "host_rival" {
		t.Fatalf("runtime moved to the refused rival: %+v", spec)
	}
}
