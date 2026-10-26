package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// remoteStatusTimeout bounds one status or request-status round trip over the
// host stream. A create is deliberately not bounded here: a dispatched creation
// carries post-dispatch uncertainty, so it keeps its caller's deadline and lets
// the host-side plugin settle it from native evidence.
const remoteStatusTimeout = 10 * time.Second

type remoteProbe struct {
	online        bool
	detail        string
	probedAt      time.Time
	lastSuccessAt time.Time
}

// remoteBackend is the Hub's PluginRuntime over one host connection. It sends
// the three Runtime methods over the command stream and judges their answers by
// the same rule the local stdio host uses.
type remoteBackend struct {
	hostID string
	specs  []model.RuntimeSpec

	mu     sync.Mutex
	conn   *Connection
	probes map[string]remoteProbe
	cause  string
}

func newRemoteBackend(hostID string, specs []model.RuntimeSpec, conn *Connection) *remoteBackend {
	return &remoteBackend{hostID: hostID, specs: specs, conn: conn, probes: map[string]remoteProbe{}}
}

// setCause records why this host's generation ended, so a listing keeps the
// disconnect cause visible after the connection is gone.
func (b *remoteBackend) setCause(cause string) {
	b.mu.Lock()
	b.cause = cause
	b.mu.Unlock()
}

func (b *remoteBackend) connection() (*Connection, error) {
	b.mu.Lock()
	conn := b.conn
	cause := b.cause
	b.mu.Unlock()
	if conn == nil {
		if cause == "" {
			cause = "host has not reconnected since the Hub started"
		}
		return nil, errors.New(cause)
	}
	if conn.Dead() {
		if c := conn.Cause(); c != "" {
			cause = c
		}
		if cause == "" {
			cause = "host command stream is not available"
		}
		return nil, errors.New(cause)
	}
	return conn, nil
}

func (b *remoteBackend) DeclaredRuntimes() []model.RuntimeSpec {
	out := make([]model.RuntimeSpec, len(b.specs))
	copy(out, b.specs)
	return out
}

func (b *remoteBackend) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	b.mu.Lock()
	probe, known := b.probes[spec.ID]
	cause := b.cause
	conn := b.conn
	b.mu.Unlock()
	if conn != nil && conn.Dead() && conn.Cause() != "" {
		cause = conn.Cause()
	}
	if conn == nil && cause == "" {
		cause = "host has not reconnected since the Hub started"
	}
	if !known && cause == "" {
		return spec
	}
	return applyRemoteProbe(spec, probe, cause)
}

func (b *remoteBackend) RuntimeStatus(ctx context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	conn, err := b.connection()
	if err != nil {
		return b.recordProbe(spec, remoteProbe{detail: err.Error()})
	}
	callCtx, cancel := context.WithTimeout(ctx, remoteStatusTimeout)
	defer cancel()
	raw, _, cerr := conn.Call(callCtx, "runtime.status", map[string]string{"runtime_id": spec.ID})
	if cerr != nil {
		return b.recordProbe(spec, remoteProbe{detail: cerr.Error()})
	}
	var observed model.RuntimeSpec
	if uerr := json.Unmarshal(raw, &observed); uerr != nil {
		return b.recordProbe(spec, remoteProbe{detail: fmt.Sprintf("invalid runtime.status result: %v", uerr)})
	}
	return b.recordProbe(spec, remoteProbe{online: observed.Online, detail: observed.Error})
}

func (b *remoteBackend) recordProbe(spec model.RuntimeSpec, probe remoteProbe) model.RuntimeSpec {
	now := time.Now().UTC()
	probe.probedAt = now
	b.mu.Lock()
	if probe.online {
		probe.lastSuccessAt = now
	} else {
		probe.lastSuccessAt = b.probes[spec.ID].lastSuccessAt
	}
	b.probes[spec.ID] = probe
	cause := b.cause
	conn := b.conn
	b.mu.Unlock()
	if conn != nil && conn.Dead() && conn.Cause() != "" {
		cause = conn.Cause()
	}
	return applyRemoteProbe(spec, probe, cause)
}

// applyRemoteProbe renders one probe into a routing view. A non-empty cause means
// the host's command stream has ended: the last probe's online answer is stale, so
// the runtime is offline immediately with the disconnect reason instead of waiting
// for the next probe cycle. The last successful heartbeat is kept either way.
func applyRemoteProbe(spec model.RuntimeSpec, probe remoteProbe, cause string) model.RuntimeSpec {
	if probe.probedAt.IsZero() {
		spec.Online = false
		if cause != "" {
			spec.Error = cause
		}
		return spec
	}
	if !probe.lastSuccessAt.IsZero() {
		at := probe.lastSuccessAt
		spec.LastHeartbeatAt = &at
	} else {
		spec.LastHeartbeatAt = nil
	}
	if cause != "" {
		spec.Online = false
		spec.Error = cause
		return spec
	}
	spec.Online = probe.online
	spec.Error = ""
	if !probe.online {
		spec.Error = probe.detail
		if spec.Error == "" {
			spec.Error = "runtime reported it is unavailable"
		}
	}
	return spec
}

func (b *remoteBackend) CreateRuntimeSession(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	conn, err := b.connection()
	if err != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: false, Err: err}
	}
	raw, dispatched, cerr := conn.Call(ctx, "runtime.create_session", req)
	if cerr != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: dispatched, Err: cerr}
	}
	var result model.RuntimeCreateResult
	if uerr := json.Unmarshal(raw, &result); uerr != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: true,
			Err:        fmt.Errorf("invalid runtime.create_session result: %w", uerr),
		}
	}
	result, verr := model.ValidateRuntimeCreateResult(req.Runtime, result)
	if verr != nil {
		return result, model.RuntimeDeliveryError{Dispatched: true, Err: verr}
	}
	return result, nil
}

func (b *remoteBackend) RuntimeRequestStatus(ctx context.Context, spec model.RuntimeSpec, requestID string) (model.RuntimeCreateResult, error) {
	conn, err := b.connection()
	if err != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: false, Err: err}
	}
	params := map[string]string{"runtime_id": spec.ID, "request_id": requestID}
	callCtx, cancel := context.WithTimeout(ctx, remoteStatusTimeout)
	defer cancel()
	raw, dispatched, cerr := conn.Call(callCtx, "runtime.request_status", params)
	if cerr != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: dispatched, Err: cerr}
	}
	var result model.RuntimeCreateResult
	if uerr := json.Unmarshal(raw, &result); uerr != nil {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
			Dispatched: true,
			Err:        fmt.Errorf("invalid runtime.request_status result: %w", uerr),
		}
	}
	result, verr := model.ValidateRuntimeCreateResult(spec.ID, result)
	if verr != nil {
		return result, model.RuntimeDeliveryError{Dispatched: true, Err: verr}
	}
	return result, nil
}
