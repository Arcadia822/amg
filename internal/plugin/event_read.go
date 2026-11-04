package plugin

import (
	"context"

	"github.com/arcadia/amg/pkg/model"
)

func (r *Registry) EventRead(ctx context.Context, event model.Event) error {
	r.mu.RLock()
	app := r.compiled[event.AppID]
	var host *ExternalPluginHost
	if !r.closed && app != nil && app.App.Enabled && app.App.ReadReceipts {
		host = r.hosts[app.App.PluginID]
	}
	r.mu.RUnlock()
	if host == nil || !host.isEnabled() {
		return nil
	}
	var result struct{}
	return host.call(ctx, "event.read", map[string]any{"app_id": event.AppID, "event": event}, &result)
}
