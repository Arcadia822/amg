package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// countingRuntime is a local PluginRuntime that records the requests routed to it.
type countingRuntime struct {
	mu      sync.Mutex
	specs   []model.RuntimeSpec
	creates []model.RuntimeCreateRequest
	queried []string
	receipt model.RuntimeCreateResult
}

func (c *countingRuntime) DeclaredRuntimes() []model.RuntimeSpec { return c.specs }

func (c *countingRuntime) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	spec.Online = true
	return spec
}

func (c *countingRuntime) RuntimeStatus(_ context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	spec.Online = true
	return spec
}

func (c *countingRuntime) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.creates = append(c.creates, req)
	return c.receipt, nil
}

func (c *countingRuntime) RuntimeRequestStatus(_ context.Context, _ model.RuntimeSpec, id string) (model.RuntimeCreateResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.queried = append(c.queried, id)
	return c.receipt, nil
}

func (c *countingRuntime) createCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.creates)
}

func newTestDirectory(t *testing.T) *Directory {
	t.Helper()
	dir, err := NewDirectory(Options{DataDir: t.TempDir(), ProbeInterval: time.Hour})
	if err != nil {
		t.Fatalf("NewDirectory: %v", err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return dir
}

func remoteRegistration(hostID string, ids ...string) model.HostRegistration {
	specs := make([]model.RuntimeSpec, 0, len(ids))
	for _, id := range ids {
		specs = append(specs, model.RuntimeSpec{ID: id, Name: id, PluginID: hostID, Enabled: true})
	}
	return model.HostRegistration{Version: model.HostTransportVersion, HostID: hostID, Runtimes: specs}
}

func TestClaimLocalRejectsRemoteAndForeignOwners(t *testing.T) {
	d := newTestDirectory(t)
	if _, err := d.Register(context.Background(), remoteRegistration("host_a", "shared")); err != nil {
		t.Fatalf("register host_a: %v", err)
	}

	// A local plugin may not take a remote-owned id.
	backend := &countingRuntime{}
	err := d.ClaimLocal("plugin_b", []Claim{{Spec: model.RuntimeSpec{ID: "shared", Enabled: true}, Backend: backend}})
	if !errors.Is(err, ErrRuntimeConflict) {
		t.Fatalf("expected a conflict against the remote owner, got %v", err)
	}

	// A second local plugin may not take the id either.
	if err := d.ClaimLocal("plugin_a", []Claim{{Spec: model.RuntimeSpec{ID: "local_only", Enabled: true}, Backend: backend}}); err != nil {
		t.Fatalf("claim local_only: %v", err)
	}
	err = d.ClaimLocal("plugin_c", []Claim{{Spec: model.RuntimeSpec{ID: "local_only", Enabled: true}, Backend: backend}})
	if !errors.Is(err, ErrRuntimeConflict) {
		t.Fatalf("expected a conflict against the local owner, got %v", err)
	}
}

func TestReleaseLocalFreesClaimsForReuse(t *testing.T) {
	d := newTestDirectory(t)
	backend := &countingRuntime{}
	if err := d.ClaimLocal("plugin_a", []Claim{{Spec: model.RuntimeSpec{ID: "target", Enabled: true}, Backend: backend}}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	d.ReleaseLocal("plugin_a")
	if _, ok := d.Runtime("target"); ok {
		t.Fatal("a released runtime must not resolve")
	}
	if err := d.ClaimLocal("plugin_b", []Claim{{Spec: model.RuntimeSpec{ID: "target", Enabled: true}, Backend: backend}}); err != nil {
		t.Fatalf("a released id must be claimable by another owner: %v", err)
	}
}

func TestDisabledOwnerReservesButDoesNotRoute(t *testing.T) {
	d := newTestDirectory(t)
	backend := &countingRuntime{}
	if err := d.ClaimLocal("plugin_a", []Claim{{Spec: model.RuntimeSpec{ID: "target", Enabled: true}, Backend: backend}}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	// Disable publishes the claim again with Enabled=false: the id stays reserved.
	if err := d.ClaimLocal("plugin_a", []Claim{{Spec: model.RuntimeSpec{ID: "target", Enabled: false}, Backend: backend}}); err != nil {
		t.Fatalf("re-claim disabled: %v", err)
	}
	if _, ok := d.Runtime("target"); ok {
		t.Fatal("a disabled owner's runtime must not be routable")
	}
	for _, spec := range d.Runtimes() {
		if spec.ID == "target" {
			t.Fatal("a disabled owner's runtime must not be listed as routable")
		}
	}
	// The id is still reserved against a rival.
	err := d.ClaimLocal("plugin_b", []Claim{{Spec: model.RuntimeSpec{ID: "target", Enabled: true}, Backend: backend}})
	if !errors.Is(err, ErrRuntimeConflict) {
		t.Fatalf("a disabled owner must keep the id reserved, got %v", err)
	}
}

func TestRegisterRejectsWholeBatchOnConflict(t *testing.T) {
	d := newTestDirectory(t)
	if _, err := d.Register(context.Background(), remoteRegistration("host_a", "keep", "conflict")); err != nil {
		t.Fatalf("register host_a: %v", err)
	}
	// A batch that names one owned id is refused in full, including the free id.
	_, err := d.Register(context.Background(), remoteRegistration("host_b", "brand_new", "conflict"))
	if !errors.Is(err, ErrRuntimeConflict) {
		t.Fatalf("expected the whole batch refused, got %v", err)
	}
	if _, ok := d.Runtime("brand_new"); ok {
		t.Fatal("a refused batch must not publish any of its ids")
	}
}

func TestIdenticalReRegistrationWhileLiveIsRefused(t *testing.T) {
	d := newTestDirectory(t)
	reg := remoteRegistration("host_a", "target")
	res, err := d.Register(context.Background(), reg)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	// A second identical registration while the first stream is live is refused so a
	// duplicate connection never splits the command queue.
	_, err = d.Register(context.Background(), reg)
	if !errors.Is(err, ErrHostAlreadyConnected) {
		t.Fatalf("expected already-connected on a live duplicate, got %v", err)
	}
	if got, cerr := d.Connection("host_a", res.Generation); cerr != nil || got == nil {
		t.Fatal("the original generation must stay the live one")
	}
}

func TestStaleGenerationIsIsolated(t *testing.T) {
	d := newTestDirectory(t)
	res, err := d.Register(context.Background(), remoteRegistration("host_a", "target"))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	stale := res.Generation

	// The first stream ends and the host reconnects under a fresh generation, which is
	// the only state where a stale generation can be confused with the live one.
	d.Detach("host_a", stale, "stream dropped")
	current, err := d.Register(context.Background(), remoteRegistration("host_a", "target"))
	if err != nil {
		t.Fatalf("re-register: %v", err)
	}
	if current.Generation == stale {
		t.Fatal("a re-registration must produce a fresh generation")
	}

	// A stale detach is a no-op: it can never remove the newer connection.
	d.Detach("host_a", stale, "stale detach")
	if _, cerr := d.Connection("host_a", current.Generation); cerr != nil {
		t.Fatalf("a stale detach must not end the live generation: %v", cerr)
	}

	// A result addressed to the old generation is refused, never applied to a waiter
	// of the new one.
	err = d.Deliver("host_a", model.HostResultFrame{Generation: stale, RPC: model.HostRPC{JSONRPC: "2.0", ID: 1}})
	if !errors.Is(err, ErrGenerationGone) {
		t.Fatalf("expected a stale result refused, got %v", err)
	}
}

func TestRegisterRejectsUnsupportedVersion(t *testing.T) {
	d := newTestDirectory(t)
	_, err := d.Register(context.Background(), model.HostRegistration{Version: 99, HostID: "host_a"})
	if !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("expected an unsupported-version refusal, got %v", err)
	}
}

func TestSnapshotPersistsOwnershipAcrossRestart(t *testing.T) {
	dataDir := t.TempDir()
	first, err := NewDirectory(Options{DataDir: dataDir, ProbeInterval: time.Hour})
	if err != nil {
		t.Fatalf("first NewDirectory: %v", err)
	}
	if _, err := first.Register(context.Background(), remoteRegistration("host_a", "kept_target")); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	second, err := NewDirectory(Options{DataDir: dataDir, ProbeInterval: time.Hour})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	spec, ok := second.Runtime("kept_target")
	if !ok {
		t.Fatal("ownership must survive a Hub restart")
	}
	if spec.Online {
		t.Fatal("a restarted Hub must start every remote offline until it reconnects")
	}

	// The persisted owner still holds the id against a rival after restart.
	_, err = second.Register(context.Background(), remoteRegistration("host_b", "kept_target"))
	if !errors.Is(err, ErrRuntimeConflict) {
		t.Fatalf("expected the persisted owner to block a rival after restart, got %v", err)
	}
}

func TestCorruptSnapshotFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, stateFileName), []byte("{ not json"), 0o600); err != nil {
		t.Fatalf("write corrupt snapshot: %v", err)
	}
	if _, err := NewDirectory(Options{DataDir: dataDir, ProbeInterval: time.Hour}); err == nil {
		t.Fatal("a corrupt snapshot must fail startup, not be replaced with an empty directory")
	}
	// The corrupt bytes are still on disk: startup never overwrote them.
	raw, err := os.ReadFile(filepath.Join(dataDir, stateFileName))
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	if !strings.Contains(string(raw), "not json") {
		t.Fatalf("startup must leave the corrupt snapshot untouched, got %q", raw)
	}
}

func TestSnapshotDuplicateRuntimeFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	state := persistedDirectory{
		Version: model.HostTransportVersion,
		Hosts: map[string]persistedHost{
			"host_a": {Runtimes: []model.RuntimeSpec{{ID: "dup", Enabled: true}}},
			"host_b": {Runtimes: []model.RuntimeSpec{{ID: "dup", Enabled: true}}},
		},
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, stateFileName), raw, 0o600); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	if _, err := NewDirectory(Options{DataDir: dataDir, ProbeInterval: time.Hour}); err == nil {
		t.Fatal("a snapshot declaring one id twice must fail startup")
	}
}

func TestPendingCreateQuotaSaturatesIndependentlyOfQueries(t *testing.T) {
	d := newTestDirectory(t)
	res, err := d.Register(context.Background(), remoteRegistration("host_a", "target"))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	conn, err := d.Connection("host_a", res.Generation)
	if err != nil {
		t.Fatalf("connection: %v", err)
	}
	// Simulate an attached stream without a real HTTP writer.
	if !conn.attach() {
		t.Fatal("attach the test connection")
	}
	// Drain the command queue as a stand-in for the SSE writer. A query is answered
	// so its caller completes; a creation is marked written but never answered, so its
	// caller keeps holding its pending slot.
	drainDone := make(chan struct{})
	defer close(drainDone)
	go func() {
		for {
			select {
			case out := <-conn.queue:
				isQuery := out.frame.RPC.Method != "runtime.create_session"
				conn.mu.Lock()
				if out.state == outboundQueued {
					out.state = outboundWritten
					close(out.done)
				}
				conn.mu.Unlock()
				if isQuery {
					_ = conn.Deliver(model.HostResultFrame{
						Generation: out.frame.Generation,
						RPC:        model.HostRPC{JSONRPC: "2.0", ID: out.frame.RPC.ID, Result: json.RawMessage(`{}`)},
					})
				}
			case <-drainDone:
				return
			}
		}
	}()

	// Fill the creation quota to its bound. Each caller holds its slot because no
	// answer ever comes back.
	creatorsCtx, cancelCreators := context.WithCancel(context.Background())
	defer cancelCreators()
	launched := make(chan struct{}, maxPendingCreates+8)
	for range maxPendingCreates {
		go func() {
			_, _, _ = conn.Call(creatorsCtx, "runtime.create_session", map[string]string{"request_id": "r"})
			launched <- struct{}{}
		}()
	}
	// Wait until the pending creation count reaches the bound, which is the state the
	// overflow guard must refuse in.
	waitDeadline := time.Now().Add(3 * time.Second)
	for {
		conn.mu.Lock()
		pending := conn.pendingCreates
		conn.mu.Unlock()
		if pending >= maxPendingCreates {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatal("pending creations never filled the quota")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// With the creation quota exhausted, a 65th creation is refused before send.
	_, dispatched, err := conn.Call(context.Background(), "runtime.create_session", map[string]string{"request_id": "overflow"})
	if err == nil {
		t.Fatal("a creation past the bound must be refused")
	}
	if dispatched {
		t.Fatal("a refused creation must be reported as never dispatched")
	}

	// A status query still goes through on its own quota: it is accepted and written
	// to the stream even though creations are saturated.
	qctx, qcancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer qcancel()
	_, _, qerr := conn.Call(qctx, "runtime.status", map[string]string{"runtime_id": "target"})
	if qerr != nil {
		t.Fatalf("a query must stay available while creations are saturated: %v", qerr)
	}

	// Releasing the pending creations frees the creation quota again: the next creation
	// passes the quota guard and is written to the stream. It is dispatched even though
	// this drain never answers it.
	cancelCreators()
	for range maxPendingCreates {
		select {
		case <-launched:
		case <-time.After(3 * time.Second):
			t.Fatal("pending creations never returned after cancel")
		}
	}
	afterCtx, afterCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer afterCancel()
	// This drain never answers a creation, so the caller blocks until its deadline;
	// the proof the quota freed is that the frame was admitted and dispatched rather
	// than refused before send.
	_, dispatched, _ = conn.Call(afterCtx, "runtime.create_session", map[string]string{"request_id": "after"})
	if !dispatched {
		t.Fatal("a creation after the backlog clears must be admitted and dispatched")
	}
}
