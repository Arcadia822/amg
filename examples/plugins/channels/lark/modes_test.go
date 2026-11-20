package main

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// appWithModes rewrites the embedded manifest's declaration, so each case
// differs only in the conversation shapes this process is told to serve.
func appWithModes(t *testing.T, modes ...string) model.App {
	t.Helper()
	app := mustLoadApp(t)
	for i := range app.Capabilities {
		if app.Capabilities[i].Name == model.BotChannelCapability {
			app.Capabilities[i].Modes = modes
		}
	}
	return app
}

// toolNames lists the tool surface in registration order, which is what the
// gateway merges into the catalog.
func toolNames(tools []plugin.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

// TestToolSurfaceFollowsDeclaredModes proves the manifest is the authority for
// what this process advertises: a shape without its tool would promise work it
// cannot do, and a tool without its shape would advertise an undeclared
// capability.
func TestToolSurfaceFollowsDeclaredModes(t *testing.T) {
	groupTools := []string{
		batchFetchToolName,
		batchDecideToolName,
		groupReplyToolName,
		groupEscalateToolName,
	}
	cases := []struct {
		name  string
		modes []string
		want  []string
	}{
		{
			name:  "all shapes",
			modes: model.BotChannelModes(),
			want:  append([]string{replyToolName, threadToolName}, groupTools...),
		},
		{
			name:  "core only",
			modes: []string{model.BotChannelModeCore},
			want:  []string{replyToolName},
		},
		{
			name:  "thread only",
			modes: []string{model.BotChannelModeThread},
			want:  []string{threadToolName},
		},
		{
			name:  "group only",
			modes: []string{model.BotChannelModeGroup},
			want:  groupTools,
		},
		{
			name:  "group thread only",
			modes: []string{model.BotChannelModeGroupThread},
			want:  groupTools,
		},
	}
	for _, tc := range cases {
		b := &bridge{app: appWithModes(t, tc.modes...)}
		if got := toolNames(b.tools()); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: tool surface is %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestGroupManagementRequiresAGroupMode proves a deployment that declares no
// group shape refuses group management before touching a store or the platform.
func TestGroupManagementRequiresAGroupMode(t *testing.T) {
	b := &bridge{app: appWithModes(t, model.BotChannelModeCore)}
	_, err := b.handleManage(context.Background(), nil, "group.arm", nil)
	if !errors.Is(err, model.ErrForbidden) {
		t.Fatalf("group management without a declared group shape must be forbidden, got %v", err)
	}
}

// TestGroupResourcesFollowGroupMode proves a core-only deployment neither
// declares group resources nor accepts them in its own validation.
func TestGroupResourcesFollowGroupMode(t *testing.T) {
	instance := model.AppResource{ID: "feishu_instance"}
	group := model.AppResource{ID: "feishu_grp_1"}

	without := &bridge{
		app:            appWithModes(t, model.BotChannelModeCore),
		resource:       instance,
		groupResources: []model.AppResource{group},
	}
	if got := without.allResources(); len(got) != 1 || got[0].ID != instance.ID {
		t.Fatalf("a core-only deployment must declare no group resource, got %+v", got)
	}
	if without.isDeclaredGroupResource(group.ID) {
		t.Fatal("a core-only deployment must not accept a group resource")
	}

	with := &bridge{
		app:            appWithModes(t, model.BotChannelModeGroup),
		resource:       instance,
		groupResources: []model.AppResource{group},
	}
	if got := with.allResources(); len(got) != 2 {
		t.Fatalf("a group deployment must declare its group resources, got %+v", got)
	}
	if !with.isDeclaredGroupResource(group.ID) {
		t.Fatal("a group deployment must accept its declared group resource")
	}
}

// TestManifestMustDeclareKnownModes proves the process fails at startup instead
// of registering an empty surface or silently accepting a mode Core would reject.
func TestManifestMustDeclareKnownModes(t *testing.T) {
	if err := requireDeclaredModes(appWithModes(t)); err == nil || !strings.Contains(err.Error(), "without modes") {
		t.Fatalf("a manifest without modes must be refused, got %v", err)
	}
	if err := requireDeclaredModes(appWithModes(t, "dm")); err == nil || !strings.Contains(err.Error(), "unsupported mode") {
		t.Fatalf("an unknown mode must be refused, got %v", err)
	}
	if err := requireDeclaredModes(appWithModes(t, model.BotChannelModeCore)); err != nil {
		t.Fatalf("a declared known mode must pass: %v", err)
	}
}

// TestGroupIntakeFollowsGroupMode proves the gate covers every group message,
// not only the customer-group branch: a core-only deployment stores nothing from
// a group, while the same message with a declared group shape still lands.
func TestGroupIntakeFollowsGroupMode(t *testing.T) {
	groupMessage := messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_mode_1"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("hello"),
		CreateTime:  new("1700000000000"),
	})

	coreOnly := newFakeApp()
	without := newBridge(t, coreOnly)
	without.app = appWithModes(t, model.BotChannelModeCore)
	if err := without.onMessage(context.Background(), groupMessage); err != nil {
		t.Fatalf("a dropped group message is still acknowledged: %v", err)
	}
	if events := coreOnly.events(); len(events) != 0 {
		t.Fatalf("a core-only deployment must not store a group message, got %d event(s)", len(events))
	}

	grouped := newFakeApp()
	with := newBridge(t, grouped)
	if err := with.onMessage(context.Background(), groupMessage); err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if events := grouped.events(); len(events) != 1 {
		t.Fatalf("a group deployment must still store the message, got %d event(s)", len(events))
	}
}

// TestScheduleFireIsInertWithoutAGroupMode proves a leftover reconcile schedule
// from an earlier manifest cannot keep slicing batches after the shape is gone.
func TestScheduleFireIsInertWithoutAGroupMode(t *testing.T) {
	b := &bridge{app: appWithModes(t, model.BotChannelModeCore)}
	if err := b.handleScheduleFire(context.Background(), nil, model.ScheduleFire{}); err != nil {
		t.Fatalf("a schedule fired without a group shape must be a no-op, got %v", err)
	}
}
