package runtime

import (
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// TestRemoteBackendReportsDisconnectImmediately pins the disconnect boundary: once a
// host's command stream has ended, the next cached read is offline with the
// disconnect cause, not the stale online answer of the last successful probe. The
// last successful heartbeat is preserved, because it records when the runtime was
// last observed rather than what state it is in now.
func TestRemoteBackendReportsDisconnectImmediately(t *testing.T) {
	spec := model.RuntimeSpec{ID: "target", Name: "Target", Enabled: true}
	conn := newConnection("host_a", 1)
	backend := newRemoteBackend("host_a", []model.RuntimeSpec{spec}, conn)

	online := backend.recordProbe(spec, remoteProbe{online: true})
	if !online.Online {
		t.Fatalf("expected the successful probe to report online, got %+v", online)
	}
	if online.LastHeartbeatAt == nil {
		t.Fatal("expected the successful probe to record a heartbeat")
	}
	heartbeat := *online.LastHeartbeatAt

	// The host process exits: its stream ends and the connection records the cause.
	conn.Close("command stream ended by the host")

	got := backend.CachedRuntimeStatus(spec)
	if got.Online {
		t.Fatalf("a dead command stream must not keep reporting online, got %+v", got)
	}
	if got.Error != "command stream ended by the host" {
		t.Fatalf("expected the disconnect cause, got %q", got.Error)
	}
	if got.LastHeartbeatAt == nil || !got.LastHeartbeatAt.Equal(heartbeat) {
		t.Fatalf("expected the last successful heartbeat to be preserved, got %v want %v", got.LastHeartbeatAt, heartbeat)
	}
}

// TestRemoteBackendLiveProbeStaysAuthoritative pins the opposite direction: with a
// live stream and a successful probe, the runtime is online and the probe's own
// error field is cleared rather than a stale cause leaking in.
func TestRemoteBackendLiveProbeStaysAuthoritative(t *testing.T) {
	spec := model.RuntimeSpec{ID: "target", Enabled: true}
	conn := newConnection("host_a", 1)
	backend := newRemoteBackend("host_a", []model.RuntimeSpec{spec}, conn)

	got := backend.recordProbe(spec, remoteProbe{online: true})
	if !got.Online || got.Error != "" {
		t.Fatalf("expected a live successful probe to be online without an error, got %+v", got)
	}

	failed := backend.recordProbe(spec, remoteProbe{detail: "runtime is restarting"})
	if failed.Online {
		t.Fatalf("a failed probe on a live stream must report offline, got %+v", failed)
	}
	if failed.Error != "runtime is restarting" {
		t.Fatalf("expected the probe detail, got %q", failed.Error)
	}
}
