package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
	sdk "github.com/arcadia/amg/pkg/plugin"
)

// fetchAppTools asks the plugin for the tools its Apps provide. A plugin that
// predates the method has none, which is not an error.
func (h *ExternalPluginHost) fetchAppTools(ctx context.Context) (map[string][]model.AppToolDefinition, error) {
	if !h.isEnabled() || h.manifest.Command == "" {
		return nil, nil
	}
	var resp struct {
		Tools []struct {
			App         string         `json:"app"`
			Name        string         `json:"name"`
			Description string         `json:"description"`
			InputSchema map[string]any `json:"input_schema"`
			ResourceID  string         `json:"resource_id,omitempty"`
		} `json:"tools"`
	}
	if err := h.call(ctx, "app.tools", nil, &resp); err != nil {
		if isMethodNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	byApp := make(map[string][]model.AppToolDefinition)
	for _, tool := range resp.Tools {
		if strings.TrimSpace(tool.App) == "" || strings.TrimSpace(tool.Name) == "" {
			continue
		}
		byApp[tool.App] = append(byApp[tool.App], model.AppToolDefinition{
			Name:        tool.Name,
			Description: tool.Description,
			InputSchema: tool.InputSchema,
			App:         tool.App,
			ResourceID:  tool.ResourceID,
		})
	}
	return byApp, nil
}

// callAppTool executes one App tool on the live process. The scope is bound to
// the generation before the request is written, so a reverse publish from
// inside the tool can resolve it; the binding is released however the call
// ends, and a later reverse request for the same id is refused.
func (h *ExternalPluginHost) callAppTool(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	g, err := h.currentGeneration()
	if err != nil {
		return nil, err
	}
	scopeID, release := g.bindToolScope(call.App, call.Scope)
	defer release()
	caller := call.Scope.Caller()
	params := map[string]any{
		"app_id":   call.App,
		"scope_id": scopeID,
		"name":     call.Name,
		"input":    json.RawMessage(args),
		"caller": map[string]any{
			"session_id":   caller.SessionID,
			"owner_id":     caller.OwnerID,
			"operation_id": caller.OperationID,
		},
	}
	var raw json.RawMessage
	if _, err := g.request(ctx, "app.tool.call", params, &raw); err != nil {
		return nil, err
	}
	return decodeAppJSONResult(h.manifest.ID, "tool", raw)
}

func (h *ExternalPluginHost) sendAppMessage(ctx context.Context, scope model.ToolCallScope, req model.AppSendRequest) (any, error) {
	g, err := h.currentGeneration()
	if err != nil {
		return nil, err
	}
	scopeID, release := g.bindToolScope(req.AppID, scope)
	defer release()
	caller := scope.Caller()
	params := map[string]any{
		"app_id":   req.AppID,
		"scope_id": scopeID,
		"request":  req,
		"caller": map[string]any{
			"session_id":   caller.SessionID,
			"owner_id":     caller.OwnerID,
			"operation_id": caller.OperationID,
		},
	}
	var raw json.RawMessage
	if _, err := g.request(ctx, "app.message.send", params, &raw); err != nil {
		return nil, err
	}
	return decodeAppJSONResult(h.manifest.ID, "outbound send", raw)
}

func decodeAppJSONResult(pluginID, kind string, raw json.RawMessage) (any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(raw))
	// Numbers keep their exact lexical form. Decoding through float64 would
	// round an identifier past 2^53 and re-marshal a different value than the
	// App returned. The frame parser already guaranteed exactly one JSON value,
	// so a single decode is the whole result.
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("plugin %s returned an invalid %s result: %w", pluginID, kind, err)
	}
	return decoded, nil
}

// activateApps binds one background App scope per declared App and sends
// ctx.activate, then discovers the plugin's tools. The scopes live in the
// current generation; a plugin restart drops them with the process.
func (h *ExternalPluginHost) activateApps(ctx context.Context, provider model.AppScopeProvider) (map[string][]model.AppToolDefinition, error) {
	g, err := h.currentGeneration()
	if err != nil {
		return nil, err
	}
	tools, toolsErr := h.fetchAppTools(ctx)
	for _, app := range h.CachedApps() {
		appCtx, err := provider.AppContext(app.ID)
		if err != nil {
			h.recordErr(fmt.Errorf("bind app %q background scope: %w", app.ID, err))
			continue
		}
		scopeID, release := g.bindAppScope(app.ID, appCtx)
		var resp map[string]any
		if err := g.call(ctx, "ctx.activate", map[string]any{
			"app_id":   app.ID,
			"scope_id": scopeID,
		}, &resp); err != nil {
			release()
			if !isMethodNotFound(err) {
				h.recordErr(fmt.Errorf("activate app %q: %w", app.ID, err))
			}
			continue
		}
		if app.ScheduleHandler {
			if binder, ok := provider.(model.AppScheduleBinder); ok {
				genTag := fmt.Sprintf("%s:%d:%s", h.manifest.ID, g.gen, scopeID)
				boundAppID := app.ID
				boundScopeID := scopeID
				boundGen := g
				if err := binder.SetAppScheduleHandler(ctx, boundAppID, genTag, func(fireCtx context.Context, fire model.ScheduleFire) {
					var fireResp map[string]any
					if callErr := boundGen.call(fireCtx, "app.schedule.fire", map[string]any{
						"app_id":   boundAppID,
						"scope_id": boundScopeID,
						"fire":     fire,
					}, &fireResp); callErr != nil {
						h.recordErr(fmt.Errorf("deliver schedule fire for app %q: %w", boundAppID, callErr))
					}
				}); err != nil {
					h.recordErr(fmt.Errorf("bind app %q schedule handler: %w", boundAppID, err))
				} else {
					g.addTeardown(func() {
						_ = binder.ClearAppScheduleHandler(context.Background(), boundAppID, genTag)
					})
				}
			}
		}
	}
	return tools, toolsErr
}

// deactivateApps retires every background scope of the live generation and
// tells the plugin to stop the workers. It is best-effort: the process is
// usually being stopped as well, and process death revokes the same scopes.
func (h *ExternalPluginHost) deactivateApps() {
	g, err := h.currentGeneration()
	if err != nil {
		return
	}
	g.runTeardowns()
	g.mu.Lock()
	ids := make([]string, 0, len(g.scopes))
	appIDs := make(map[string]string, len(g.scopes))
	for id, rec := range g.scopes {
		if rec.tool == nil {
			ids = append(ids, id)
			appIDs[id] = rec.appID
		}
	}
	g.mu.Unlock()
	for _, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		var resp map[string]any
		_ = g.call(ctx, "ctx.deactivate", map[string]any{
			"app_id":   appIDs[id],
			"scope_id": id,
		}, &resp)
		cancel()
		g.releaseScope(id)
	}
}

func (h *ExternalPluginHost) manageApp(ctx context.Context, appID, action string, input json.RawMessage) (any, error) {
	g, err := h.currentGeneration()
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	var scopeID string
	for id, rec := range g.scopes {
		if rec.tool == nil && rec.appID == appID {
			scopeID = id
			break
		}
	}
	g.mu.Unlock()
	if scopeID == "" {
		return nil, fmt.Errorf("%w: app %q has no active background scope", model.ErrForbidden, appID)
	}
	var raw json.RawMessage
	if err := g.call(ctx, "app.manage", map[string]any{
		"app_id":   appID,
		"scope_id": scopeID,
		"action":   action,
		"input":    input,
	}, &raw); err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("plugin %s returned an invalid management result: %w", h.manifest.ID, err)
	}
	return decoded, nil
}

// isMethodNotFound reports whether the peer refused a method it does not
// implement, which is a capability fact rather than a failure.
func isMethodNotFound(err error) bool {
	var wire *sdk.WireError
	return errors.As(err, &wire) && wire.Code == sdk.CodeMethodNotFound
}
