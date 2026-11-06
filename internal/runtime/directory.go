package runtime

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

const (
	// attachTimeout is how long a registered host may take to open its command
	// stream before the generation is detached. A host that never opens a stream
	// reserves its ids but is never routable.
	attachTimeout = 10 * time.Second
	// defaultProbeInterval is the status probe cadence. Probing is read-only and
	// bounded per runtime, so a poll never blocks a listing or a creation.
	defaultProbeInterval = 3 * time.Second
	probeTimeout         = 15 * time.Second
	stateFileName        = "hosts.json"
)

type ownerKind int

const (
	kindLocal ownerKind = iota
	kindRemote
)

type claim struct {
	spec       model.RuntimeSpec
	ownerID    string
	kind       ownerKind
	backend    PluginRuntime
	generation int64
}

type hostState struct {
	hostID      string
	generation  int64
	runtimes    []model.RuntimeSpec
	conn        *Connection
	lastErr     string
	attachTimer *time.Timer
}

// persistedHost is the durable ownership record of one host: the runtime ids it
// declares and the provider binding each id carries. Online state, heartbeats
// and errors are never persisted; the Hub restarts with every remote offline.
type persistedHost struct {
	Runtimes []model.RuntimeSpec `json:"runtimes"`
}

type persistedDirectory struct {
	Version int                      `json:"version"`
	Hosts   map[string]persistedHost `json:"hosts"`
}

// Options configures the Hub runtime directory.
type Options struct {
	// DataDir is the single writer's Hub state directory. The ownership snapshot
	// lives in <DataDir>/hosts.json.
	DataDir string
	// ProbeInterval overrides the status probe cadence; tests shrink it.
	ProbeInterval time.Duration
}

// Directory is the single owner of runtime ids on a Hub: which host or local
// plugin owns each id, which backend serves it, and what its last observable
// status was. Local plugin installs and remote registrations both claim here,
// so there is one routable list and never two lists with a priority rule.
type Directory struct {
	dataDir       string
	statePath     string
	probeInterval time.Duration

	mu     sync.Mutex
	claims map[string]*claim
	hosts  map[string]*hostState
	closed bool

	probeCtx    context.Context
	probeCancel context.CancelFunc
	probeWG     sync.WaitGroup

	readyHook func(hostID string, runtimeIDs []string)
}

// NewDirectory loads the persisted ownership snapshot and starts status
// probing. A corrupt or unreadable snapshot fails closed: it is reported and
// never replaced with an empty one.
func NewDirectory(opts Options) (*Directory, error) {
	dataDir := strings.TrimSpace(opts.DataDir)
	if dataDir == "" {
		return nil, errors.New("runtime directory requires a data dir")
	}
	if err := MkdirDurable(dataDir); err != nil {
		return nil, fmt.Errorf("create runtime directory state dir: %w", err)
	}
	interval := opts.ProbeInterval
	if interval <= 0 {
		interval = defaultProbeInterval
	}
	d := &Directory{
		dataDir:       dataDir,
		statePath:     filepath.Join(dataDir, stateFileName),
		probeInterval: interval,
		claims:        map[string]*claim{},
		hosts:         map[string]*hostState{},
	}
	if err := d.load(); err != nil {
		return nil, err
	}
	d.probeCtx, d.probeCancel = context.WithCancel(context.Background())
	d.probeWG.Add(1)
	go d.probeLoop()
	return d, nil
}

func (d *Directory) load() error {
	raw, err := os.ReadFile(d.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			// A fresh Hub data dir starts with no remote ownership. Local claims
			// are restored by the plugin registry, not from this file.
			return nil
		}
		return fmt.Errorf("read host ownership snapshot %s: %w", d.statePath, err)
	}
	var state persistedDirectory
	if err := json.Unmarshal(raw, &state); err != nil {
		return fmt.Errorf("parse host ownership snapshot %s: %w", d.statePath, err)
	}
	if state.Version != model.HostTransportVersion {
		return fmt.Errorf("host ownership snapshot %s has unsupported version %d", d.statePath, state.Version)
	}
	for hostID, h := range state.Hosts {
		hostID = strings.TrimSpace(hostID)
		if hostID == "" {
			return fmt.Errorf("host ownership snapshot %s contains an empty host id", d.statePath)
		}
		specs, err := sanitizeSpecs(h.Runtimes)
		if err != nil {
			return fmt.Errorf("host ownership snapshot %s: host %q: %w", d.statePath, hostID, err)
		}
		cause := "host has not reconnected since the Hub started"
		backend := newRemoteBackend(hostID, specs, nil)
		backend.setCause(cause)
		for _, spec := range specs {
			if _, exists := d.claims[spec.ID]; exists {
				return fmt.Errorf("host ownership snapshot %s declares runtime %q twice", d.statePath, spec.ID)
			}
			d.claims[spec.ID] = &claim{spec: spec, ownerID: hostID, kind: kindRemote, backend: backend}
		}
		d.hosts[hostID] = &hostState{hostID: hostID, runtimes: specs, lastErr: cause}
	}
	return nil
}

// Register accepts one whole-batch remote declaration and returns its
// generation. Any conflicting id rejects the entire batch, including an
// identical re-registration while the previous stream is still live.
func (d *Directory) Register(ctx context.Context, reg model.HostRegistration) (model.HostRegistrationResult, error) {
	if reg.Version != model.HostTransportVersion {
		return model.HostRegistrationResult{}, fmt.Errorf("%w: got %d", ErrUnsupportedVersion, reg.Version)
	}
	hostID := strings.TrimSpace(reg.HostID)
	if hostID == "" {
		return model.HostRegistrationResult{}, errors.New("host_id is required")
	}
	specs, err := sanitizeSpecs(reg.Runtimes)
	if err != nil {
		return model.HostRegistrationResult{}, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return model.HostRegistrationResult{}, errors.New("runtime directory is closed")
	}
	if h := d.hosts[hostID]; h != nil && h.conn != nil && !h.conn.Dead() {
		return model.HostRegistrationResult{}, fmt.Errorf("%w: host %q already has an active command stream", ErrHostAlreadyConnected, hostID)
	}
	for _, spec := range specs {
		if existing := d.claims[spec.ID]; existing != nil {
			if existing.kind == kindLocal || existing.ownerID != hostID {
				return model.HostRegistrationResult{}, fmt.Errorf("%w: runtime %q is already owned by %q", ErrRuntimeConflict, spec.ID, existing.ownerID)
			}
			if existing.spec.PluginID != spec.PluginID {
				return model.HostRegistrationResult{}, fmt.Errorf("%w: runtime %q is bound to provider %q, not %q", ErrRuntimeConflict, spec.ID, existing.spec.PluginID, spec.PluginID)
			}
		}
	}

	// Persist before publishing: a failed durable commit leaves ownership and
	// routing untouched.
	state := persistedDirectory{Version: model.HostTransportVersion, Hosts: map[string]persistedHost{}}
	for id, h := range d.hosts {
		state.Hosts[id] = persistedHost{Runtimes: persistableSpecs(h.runtimes)}
	}
	state.Hosts[hostID] = persistedHost{Runtimes: persistableSpecs(specs)}
	if err := d.persistLocked(state); err != nil {
		return model.HostRegistrationResult{}, err
	}

	generation := d.nextGenerationLocked(hostID)
	for id, c := range d.claims {
		if c.kind == kindRemote && c.ownerID == hostID {
			delete(d.claims, id)
		}
	}
	conn := newConnection(hostID, generation)
	backend := newRemoteBackend(hostID, specs, conn)
	for _, spec := range specs {
		d.claims[spec.ID] = &claim{spec: spec, ownerID: hostID, kind: kindRemote, backend: backend, generation: generation}
	}
	h := &hostState{hostID: hostID, generation: generation, runtimes: specs, conn: conn}
	d.hosts[hostID] = h
	conn.onAttach = func() { d.attached(hostID, generation) }
	h.attachTimer = time.AfterFunc(attachTimeout, func() {
		d.Detach(hostID, generation, "command stream was not opened within 10s")
	})

	return model.HostRegistrationResult{Version: model.HostTransportVersion, Generation: generation}, nil
}

// Connection resolves the live command stream of one generation.
func (d *Directory) Connection(hostID string, generation int64) (*Connection, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	h := d.hosts[hostID]
	if h == nil || h.generation != generation || h.conn == nil {
		return nil, ErrGenerationGone
	}
	if h.conn.Dead() {
		return nil, ErrGenerationGone
	}
	return h.conn, nil
}

// Deliver hands one POSTed result to the connection that owns its generation.
func (d *Directory) Deliver(hostID string, frame model.HostResultFrame) error {
	d.mu.Lock()
	h := d.hosts[hostID]
	if h == nil || h.generation != frame.Generation || h.conn == nil {
		d.mu.Unlock()
		return ErrGenerationGone
	}
	conn := h.conn
	d.mu.Unlock()
	if conn.Generation() != frame.Generation {
		return ErrGenerationGone
	}
	return conn.Deliver(frame)
}

// Detach ends one generation, keeping every id it owns as an offline
// tombstone. A stale generation number is a no-op, so an old detach can never
// remove a newer connection.
func (d *Directory) Detach(hostID string, generation int64, cause string) {
	d.mu.Lock()
	h := d.hosts[hostID]
	if h == nil || h.generation != generation {
		d.mu.Unlock()
		return
	}
	conn := h.conn
	h.conn = nil
	h.lastErr = cause
	if h.attachTimer != nil {
		h.attachTimer.Stop()
	}
	var backend *remoteBackend
	for _, c := range d.claims {
		if c.kind == kindRemote && c.ownerID == hostID {
			if b, ok := c.backend.(*remoteBackend); ok {
				backend = b
			}
		}
	}
	d.mu.Unlock()

	if backend != nil {
		backend.setCause(cause)
	}
	if conn != nil {
		conn.Close(cause)
	}
}

// ClaimLocal atomically replaces one local plugin's runtime claims. A claim
// that conflicts with another local plugin or with any remote ownership rejects
// the whole set; an id the plugin no longer declares is released.
func (d *Directory) ClaimLocal(ownerID string, claims []Claim) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return errors.New("runtime directory is closed")
	}
	seen := map[string]bool{}
	for _, c := range claims {
		id := strings.TrimSpace(c.Spec.ID)
		if id == "" {
			return fmt.Errorf("plugin %q declares a runtime without an id", ownerID)
		}
		if seen[id] {
			return fmt.Errorf("plugin %q declares runtime %q twice", ownerID, id)
		}
		seen[id] = true
		if existing := d.claims[id]; existing != nil && !(existing.kind == kindLocal && existing.ownerID == ownerID) {
			return fmt.Errorf("%w: runtime %q is already owned by %q", ErrRuntimeConflict, id, existing.ownerID)
		}
	}
	for id, c := range d.claims {
		if c.kind == kindLocal && c.ownerID == ownerID && !seen[id] {
			delete(d.claims, id)
		}
	}
	for _, c := range claims {
		d.claims[c.Spec.ID] = &claim{spec: withRegistrationRevision(c.Spec), ownerID: ownerID, kind: kindLocal, backend: c.Backend}
	}
	return nil
}

// ReleaseLocal frees the claims of one local plugin, used when it is
// uninstalled or demoted. A disabled plugin keeps its claims.
func (d *Directory) ReleaseLocal(ownerID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, c := range d.claims {
		if c.kind == kindLocal && c.ownerID == ownerID {
			delete(d.claims, id)
		}
	}
}

// SetReadyHook registers the callback run each time a host generation becomes
// ready. Core uses it to reconcile only the original request ids of the
// runtimes that came back.
func (d *Directory) SetReadyHook(hook func(hostID string, runtimeIDs []string)) {
	d.mu.Lock()
	d.readyHook = hook
	d.mu.Unlock()
}

func (d *Directory) attached(hostID string, generation int64) {
	d.mu.Lock()
	h := d.hosts[hostID]
	if h == nil || h.generation != generation {
		d.mu.Unlock()
		return
	}
	if h.attachTimer != nil {
		h.attachTimer.Stop()
	}
	h.lastErr = ""
	ids := make([]string, 0, len(h.runtimes))
	for _, spec := range h.runtimes {
		ids = append(ids, spec.ID)
	}
	hook := d.readyHook
	d.mu.Unlock()

	if hook != nil {
		hook(hostID, ids)
	}
	go d.probeHost(hostID, generation)
}

func (d *Directory) probeHost(hostID string, generation int64) {
	d.mu.Lock()
	h := d.hosts[hostID]
	if h == nil || h.generation != generation {
		d.mu.Unlock()
		return
	}
	targets := make([]struct {
		spec    model.RuntimeSpec
		backend PluginRuntime
	}, 0, len(h.runtimes))
	for _, spec := range h.runtimes {
		if c := d.claims[spec.ID]; c != nil {
			targets = append(targets, struct {
				spec    model.RuntimeSpec
				backend PluginRuntime
			}{spec: spec, backend: c.backend})
		}
	}
	d.mu.Unlock()
	d.probeTargets(targets)
}

func (d *Directory) probeLoop() {
	defer d.probeWG.Done()
	d.probeOnce()
	ticker := time.NewTicker(d.probeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-d.probeCtx.Done():
			return
		case <-ticker.C:
			d.probeOnce()
		}
	}
}

func (d *Directory) probeOnce() {
	d.mu.Lock()
	targets := make([]struct {
		spec    model.RuntimeSpec
		backend PluginRuntime
	}, 0, len(d.claims))
	for _, c := range d.claims {
		targets = append(targets, struct {
			spec    model.RuntimeSpec
			backend PluginRuntime
		}{spec: c.spec, backend: c.backend})
	}
	d.mu.Unlock()
	d.probeTargets(targets)
}

func (d *Directory) probeTargets(targets []struct {
	spec    model.RuntimeSpec
	backend PluginRuntime
}) {
	for _, t := range targets {
		if d.probeCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(d.probeCtx, probeTimeout)
		_ = t.backend.RuntimeStatus(ctx, t.spec)
		cancel()
	}
}

// Close stops probing and closes every live host generation. Persisted
// ownership stays on disk.
func (d *Directory) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	conns := make([]*Connection, 0, len(d.hosts))
	for _, h := range d.hosts {
		if h.conn != nil {
			conns = append(conns, h.conn)
			h.conn = nil
		}
		if h.attachTimer != nil {
			h.attachTimer.Stop()
		}
	}
	d.mu.Unlock()

	if d.probeCancel != nil {
		d.probeCancel()
	}
	for _, conn := range conns {
		conn.Close("runtime directory closed")
	}
	if d.probeCancel != nil {
		d.probeWG.Wait()
	}
	return nil
}

// Runtime resolves one claimed runtime. It performs no I/O: the status is the
// last cached probe, and being online is never a routing condition. A disabled
// owner keeps its id reserved against rivals but its runtime is not routable,
// so it resolves to nothing until the owner is enabled again.
func (d *Directory) Runtime(id string) (model.RuntimeSpec, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.RuntimeSpec{}, false
	}
	d.mu.Lock()
	c := d.claims[id]
	d.mu.Unlock()
	if c == nil || !c.spec.Enabled {
		return model.RuntimeSpec{}, false
	}
	return c.backend.CachedRuntimeStatus(c.spec), true
}

// Runtimes lists every claimed runtime in deterministic id order, local and
// remote in the same list. A disabled owner's claim is reserved but not
// routable, so it is left out of this dispatchable view.
func (d *Directory) Runtimes() []model.RuntimeSpec {
	d.mu.Lock()
	claims := make([]*claim, 0, len(d.claims))
	for _, c := range d.claims {
		if c.spec.Enabled {
			claims = append(claims, c)
		}
	}
	d.mu.Unlock()
	sort.Slice(claims, func(i, j int) bool { return claims[i].spec.ID < claims[j].spec.ID })
	out := make([]model.RuntimeSpec, 0, len(claims))
	for _, c := range claims {
		out = append(out, c.backend.CachedRuntimeStatus(c.spec))
	}
	return out
}

// CreateRuntimeSession delivers one creation request to the owning backend.
// There is no retry and no fallback: the backend reports whether the frame could
// have reached a Runtime, and Core records exactly that.
func (d *Directory) CreateRuntimeSession(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	c := d.claims[req.Runtime]
	d.mu.Unlock()
	if c == nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("runtime %q is not registered by any owner", req.Runtime),
		}
	}
	return c.backend.CreateRuntimeSession(ctx, req)
}

// RuntimeRequestStatus queries one original request id through the owning
// backend. It never re-issues a creation.
func (d *Directory) RuntimeRequestStatus(ctx context.Context, runtimeID, requestID string) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	c := d.claims[runtimeID]
	d.mu.Unlock()
	if c == nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: false,
			Err:        fmt.Errorf("runtime %q is not registered by any owner", runtimeID),
		}
	}
	return c.backend.RuntimeRequestStatus(ctx, c.spec, requestID)
}

func (d *Directory) persistLocked(state persistedDirectory) error {
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal host ownership snapshot: %w", err)
	}
	if _, err := CommitFile(d.dataDir, stateFileName, raw, 0o600); err != nil {
		return fmt.Errorf("commit host ownership snapshot: %w", err)
	}
	return nil
}

func (d *Directory) nextGenerationLocked(hostID string) int64 {
	var prev int64
	if h := d.hosts[hostID]; h != nil {
		prev = h.generation
	}
	for {
		var buf [8]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return time.Now().UnixNano()
		}
		gen := int64(binary.BigEndian.Uint64(buf[:]) & (1<<63 - 1))
		if gen != 0 && gen != prev {
			return gen
		}
	}
}

// sanitizeSpecs validates one declaration batch and strips every fact a client
// may not self-report: online state, heartbeats and errors come only from a
// probe.
func sanitizeSpecs(specs []model.RuntimeSpec) ([]model.RuntimeSpec, error) {
	seen := map[string]bool{}
	out := make([]model.RuntimeSpec, 0, len(specs))
	for _, spec := range specs {
		id := strings.TrimSpace(spec.ID)
		if id == "" {
			return nil, errors.New("a declared runtime has no id")
		}
		if seen[id] {
			return nil, fmt.Errorf("runtime %q is declared twice in one registration", id)
		}
		seen[id] = true
		out = append(out, withRegistrationRevision(model.RuntimeSpec{
			ID:          id,
			Name:        spec.Name,
			PluginID:    spec.PluginID,
			Harnesses:   spec.Harnesses,
			Description: spec.Description,
			Enabled:     spec.Enabled,
		}))
	}
	return out, nil
}

func persistableSpecs(specs []model.RuntimeSpec) []model.RuntimeSpec {
	out := make([]model.RuntimeSpec, 0, len(specs))
	for _, spec := range specs {
		out = append(out, withRegistrationRevision(model.RuntimeSpec{
			ID:          spec.ID,
			Name:        spec.Name,
			PluginID:    spec.PluginID,
			Harnesses:   spec.Harnesses,
			Description: spec.Description,
			Enabled:     spec.Enabled,
		}))
	}
	return out
}

// withRegistrationRevision stamps the stable digest of a runtime's immutable
// declaration. Online state, heartbeats and host reconnects never change it, so
// a pending Task pinned to this profile survives every liveness transition.
func withRegistrationRevision(spec model.RuntimeSpec) model.RuntimeSpec {
	harnesses := append([]string(nil), spec.Harnesses...)
	sort.Strings(harnesses)
	parts := []string{
		strings.TrimSpace(spec.ID),
		strings.TrimSpace(spec.PluginID),
		strings.TrimSpace(spec.Name),
		strings.TrimSpace(spec.Description),
		strings.Join(harnesses, "\x00"),
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x1f")))
	spec.RegistrationRevision = hex.EncodeToString(sum[:])
	return spec
}
