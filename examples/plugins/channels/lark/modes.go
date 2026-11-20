package main

import (
	"fmt"
	"strings"

	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"
)

// requireDeclaredModes proves the embedded manifest tells this process which
// conversation shapes to serve. The gateway compiles the same declaration and
// rejects an unknown mode, but the plugin must not register an empty tool
// surface when the manifest lost its capability: a process that serves nothing
// should say so at startup.
func requireDeclaredModes(app model.App) error {
	for _, capability := range app.Capabilities {
		if capability.Name != model.BotChannelCapability {
			continue
		}
		if len(capability.Modes) == 0 {
			return fmt.Errorf("embedded manifest declares %q without modes", model.BotChannelCapability)
		}
		for _, declared := range capability.Modes {
			mode := strings.TrimSpace(declared)
			if !model.IsBotChannelMode(mode) {
				return fmt.Errorf("embedded manifest declares unsupported mode %q", declared)
			}
		}
		return nil
	}
	return fmt.Errorf("embedded manifest declares no %q capability", model.BotChannelCapability)
}

// modeDeclared reports whether the embedded manifest declares one conversation
// shape. The manifest is immutable for the process lifetime, so the check reads
// it directly instead of caching a second copy of the declaration.
func (b *bridge) modeDeclared(mode string) bool {
	for _, capability := range b.app.Capabilities {
		if capability.Name != model.BotChannelCapability {
			continue
		}
		for _, declared := range capability.Modes {
			if strings.TrimSpace(declared) == mode {
				return true
			}
		}
	}
	return false
}

// groupMode reports whether this process serves group conversations at all. A
// group thread is a shape of the same group surface, so either declaration
// enables bindings, intake, management and the group tools.
func (b *bridge) groupMode() bool {
	return b.modeDeclared(model.BotChannelModeGroup) || b.modeDeclared(model.BotChannelModeGroupThread)
}

// tools registers exactly the surface the embedded manifest declares. A tool
// for an undeclared shape would advertise an ability this process does not
// promise; a declared shape without its tool would promise one it cannot serve.
func (b *bridge) tools() []plugin.Tool {
	tools := make([]plugin.Tool, 0, 6)
	if b.modeDeclared(model.BotChannelModeCore) {
		tools = append(tools, b.replyTool())
	}
	if b.modeDeclared(model.BotChannelModeThread) {
		tools = append(tools, b.threadTool())
	}
	if b.groupMode() {
		tools = append(tools,
			b.groupBatchFetchTool(),
			b.groupBatchDecideTool(),
			b.groupReplyTool(),
			b.groupEscalateTool(),
		)
	}
	return tools
}
