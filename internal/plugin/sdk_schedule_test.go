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

func TestSDKProbeScheduleDeliveryAndGenerationFence(t *testing.T) {
	env := newSDKEnv(t)
	ctx := context.Background()

	res, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "schedule_due_soon"})
	if err != nil || res["scheduled"] != true {
		t.Fatalf("schedule_due_soon failed: %+v %v", res, err)
	}

	store, err := env.svc.AppStore("sdkprobe")
	if err != nil {
		t.Fatalf("open probe store: %v", err)
	}
	readFired := func() []map[string]any {
		_, raw, err := store.Read(ctx, "fired_schedules.json")
		if err != nil || len(raw) == 0 {
			return nil
		}
		var list []map[string]any
		_ = json.Unmarshal(raw, &list)
		return list
	}

	deadline := time.Now().Add(5 * time.Second)
	for len(readFired()) == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	fired := readFired()
	if len(fired) != 1 || fired[0]["schedule_id"] != res["id"] {
		t.Fatalf("expected active plugin to receive due fire %v, got %+v", res["id"], fired)
	}

	// Schedule a second occurrence, disable the plugin before it comes due,
	// wait past its due time, and verify it waits pending while inactive.
	res2, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "schedule_due_for_disabled"})
	if err != nil || res2["scheduled"] != true {
		t.Fatalf("schedule_due_for_disabled failed: %+v %v", res2, err)
	}
	if err := env.registry.SetEnabled(ctx, "sdkprobe", false); err != nil {
		t.Fatalf("disable sdkprobe: %v", err)
	}
	time.Sleep(1500 * time.Millisecond)
	if got := len(readFired()); got != 1 {
		t.Fatalf("due work must wait while plugin is inactive, got %d fires", got)
	}

	// Re-enable plugin: the new generation binds and receives the waiting fire.
	if err := env.registry.SetEnabled(ctx, "sdkprobe", true); err != nil {
		t.Fatalf("re-enable sdkprobe: %v", err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for len(readFired()) < 2 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	fired = readFired()
	if len(fired) != 2 || fired[1]["schedule_id"] != res2["id"] {
		t.Fatalf("expected re-enabled plugin generation to receive waiting fire %v, got %+v", res2["id"], fired)
	}

	// A stale generation tag must never clear the active generation's handler.
	if err := env.svc.ClearAppScheduleHandler(ctx, "sdkprobe", "stale-gen"); err != nil {
		t.Fatalf("clear stale generation: %v", err)
	}
	res3, err := env.call(t, ctx, "probe_schedule", map[string]string{"action": "schedule_due_soon"})
	if err != nil || res3["scheduled"] != true {
		t.Fatalf("schedule after stale clear failed: %+v %v", res3, err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for len(readFired()) < 3 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(readFired()); got != 3 {
		t.Fatalf("stale generation clear must not unbind active schedule handler, got %d fires", got)
	}
}
