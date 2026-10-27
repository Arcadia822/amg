package plugin_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

// TestSDKProbeScheduleAndTypedCancel drives ctx.schedule and ctx.schedule.cancel
// through a real plugin process: the registration reaches Core's scheduler, the
// cancellation retires it, an unknown id comes back as the same typed sentinel
// an in-process caller compares against, and the kind restriction stays with the
// gateway.
func TestSDKProbeScheduleAndTypedCancel(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()

	registered, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "register_and_cancel"})
	if err != nil {
		t.Fatalf("register and cancel a schedule: %v", err)
	}
	if registered["cancelled"] != true {
		t.Fatalf("a tool-call scope must be able to cancel its own one-shot schedule, got %+v", registered)
	}

	absent, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "cancel_absent"})
	if err != nil {
		t.Fatalf("cancel an unknown schedule: %v", err)
	}
	if absent["absent"] != true {
		t.Fatalf("the SDK must reconstruct model.ErrScheduleAbsent from the wire, got %+v", absent)
	}

	refused, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "interval_refused"})
	if err != nil {
		t.Fatalf("register an interval from a tool-call scope: %v", err)
	}
	if refused["forbidden"] != true {
		t.Fatalf("a recurring schedule must stay with the background App scope, got %+v", refused)
	}
}

// TestSDKInstallAfterActivateActivatesOnce pins the install path: a plugin
// installed after Core bound its App scope must receive exactly one activation.
// A second OnActivate would start a second background worker (and a second
// outbox publisher) for the same App.
func TestSDKInstallAfterActivateActivatesOnce(t *testing.T) {
	ctx := context.Background()
	bin := buildPluginBinary(t, "./internal/plugin/testdata/sdkprobe", "sdkprobe")
	manifestDir := writeManifest(t, "sdkprobe", bin, probeSchemaJSON, nil)

	dir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{
		DataDir:           dir,
		ReservedToolNames: api.BuiltinToolNames(),
	})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
	})
	if err != nil {
		t.Fatalf("create core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	// Core binds the App scope first, so this install runs the already-bound
	// activation path rather than the deferred one.
	registry.Activate(svc)
	if err := registry.Install(ctx, manifestDir); err != nil {
		t.Fatalf("install probe plugin: %v", err)
	}

	store, err := svc.AppStore("sdkprobe")
	if err != nil {
		t.Fatalf("open the probe App store: %v", err)
	}
	activations := func() int {
		rev, raw, err := store.Read(ctx, "activations.json")
		if err != nil {
			t.Fatalf("read activations: %v", err)
		}
		if rev == model.RevisionAbsent || len(raw) == 0 {
			return 0
		}
		var count int
		if err := json.Unmarshal(raw, &count); err != nil {
			t.Fatalf("decode activations: %v", err)
		}
		return count
	}

	deadline := time.Now().Add(10 * time.Second)
	for activations() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	// A duplicate activation is sent inside the same install call, so a short
	// settle window is enough to observe it before the count is trusted.
	time.Sleep(300 * time.Millisecond)
	if got := activations(); got != 1 {
		t.Fatalf("expected exactly one activation on install, got %d", got)
	}
}
