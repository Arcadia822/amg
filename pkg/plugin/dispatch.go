package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/arcadia/amg/pkg/model"
)

// serveInbound executes one gateway request. Every request runs in its own
// goroutine, so a tool handler that blocks waiting for a reverse response can
// never stop normalize, authorize-adjacent callbacks or another tool.
func (c *conn) serveInbound(ctx context.Context, frame wireFrame) {
	defer func() {
		if r := recover(); r != nil {
			id := *frame.ID
			if frame.Method == "ask" {
				// A panic proves nothing about whether the platform received the
				// question: the outcome is unknown, never a definite failure.
				c.askFailure(id, &model.AskError{
					Code:       "channel_error",
					Message:    fmt.Sprintf("panic: %v", r),
					Dispatched: true,
				})
				return
			}
			c.respond(id, nil, &WireError{Code: CodeInternalError, Message: fmt.Sprintf("panic: %v", r)})
		}
	}()
	id := *frame.ID
	defer c.unregisterCancel(id)

	switch frame.Method {
	case "initialize":
		var params struct {
			ProtocolVersion int `json:"protocol_version"`
		}
		_ = json.Unmarshal(frame.Params, &params)
		// An omitted version means "whatever this SDK speaks"; a different
		// explicit version is a contract mismatch the gateway must see.
		if params.ProtocolVersion != 0 && params.ProtocolVersion != ProtocolVersion {
			c.respond(id, nil, &WireError{
				Code:    CodeInvalidRequest,
				Message: fmt.Sprintf("protocol version %d not supported, this SDK speaks %d", params.ProtocolVersion, ProtocolVersion),
			})
			return
		}
		c.respond(id, map[string]any{
			"protocol_version": ProtocolVersion,
			"capabilities":     map[string]any{"cancel": true},
		}, nil)
	case "apps":
		apps := make([]map[string]any, 0, len(c.handlers.Apps))
		for i := range c.handlers.Apps {
			app := &c.handlers.Apps[i]
			apps = append(apps, map[string]any{
				"id":               app.ID,
				"name":             app.Name,
				"icon":             app.Icon,
				"protected":        app.Protected,
				"retained_history": app.RetainedHistory,
				"delivery":         app.Delivery,
				"schema":           app.Schema,
				"templates":        app.Templates,
				"title_template":   app.TitleTemplate,
				"body_template":    app.BodyTemplate,
				"ask":              app.Ask,
			})
		}
		c.respond(id, apps, nil)

	case "runtimes":
		specs := make([]map[string]any, 0, len(c.handlers.Runtimes))
		for _, rt := range c.handlers.Runtimes {
			specs = append(specs, map[string]any{
				"id":          rt.ID,
				"name":        rt.Name,
				"harnesses":   rt.Harnesses,
				"description": rt.Description,
			})
		}
		c.respond(id, specs, nil)

	case "recognize":
		if c.handlers.Recognize == nil {
			c.respond(id, map[string]any{"recognized": false}, nil)
			return
		}
		var params struct {
			Headers map[string]string `json:"headers"`
			Body    json.RawMessage   `json:"body"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		recognized, event := c.handlers.Recognize(ctx, params.Headers, params.Body)
		c.respond(id, map[string]any{"recognized": recognized, "event": event}, nil)

	case "normalize":
		var params struct {
			AppID string          `json:"app_id"`
			Event json.RawMessage `json:"event"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		var event model.Event
		if err := json.Unmarshal(params.Event, &event); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		app := c.appByID(params.AppID)
		if app == nil || app.Normalize == nil {
			c.respond(id, map[string]any{"event": event}, nil)
			return
		}
		normalized, err := app.Normalize(ctx, event)
		if err != nil {
			c.respond(id, nil, WireErrorFrom(err))
			return
		}
		c.respond(id, map[string]any{"event": normalized}, nil)

	case "dispatch":
		if c.handlers.Dispatch == nil {
			c.respond(id, map[string]any{}, nil)
			return
		}
		var event model.BehaviorEvent
		if err := json.Unmarshal(frame.Params, &event); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		if err := c.handlers.Dispatch(ctx, event); err != nil {
			c.respond(id, nil, WireErrorFrom(err))
			return
		}
		c.respond(id, map[string]any{}, nil)

	case "runtime.status":
		var params struct {
			RuntimeID string `json:"runtime_id"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		rt := c.runtimeByID(params.RuntimeID)
		if rt == nil || rt.Status == nil {
			c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("runtime %q is not declared", params.RuntimeID)})
			return
		}
		status := rt.Status(ctx)
		c.respond(id, map[string]any{
			"runtime_id": rt.ID,
			"online":     status.Online,
			"state":      status.State,
			"detail":     status.Detail,
		}, nil)

	case "runtime.request_status":
		var params struct {
			RuntimeID string `json:"runtime_id"`
			RequestID string `json:"request_id"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		rt := c.runtimeByID(params.RuntimeID)
		if rt == nil {
			c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("runtime %q is not declared", params.RuntimeID)})
			return
		}
		if rt.RequestStatus == nil {
			c.respond(id, nil, &WireError{Code: CodeMethodNotFound, Message: fmt.Sprintf("runtime %q cannot query request status", rt.ID)})
			return
		}
		result, err := rt.RequestStatus(ctx, params.RequestID)
		if err != nil {
			c.respond(id, nil, WireErrorFrom(err))
			return
		}
		c.respond(id, result, nil)

	case "runtime.create_session":
		var req model.RuntimeCreateRequest
		if err := json.Unmarshal(frame.Params, &req); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		rt := c.runtimeByID(req.Runtime)
		if rt == nil {
			c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("runtime %q is not declared", req.Runtime)})
			return
		}
		if rt.CreateSession == nil {
			c.respond(id, nil, &WireError{Code: CodeMethodNotFound, Message: fmt.Sprintf("runtime %q cannot create sessions", rt.ID)})
			return
		}
		result, err := rt.CreateSession(ctx, req)
		if err != nil {
			c.respond(id, nil, WireErrorFrom(err))
			return
		}
		c.respond(id, result, nil)

	case "app.tools":
		tools := make([]map[string]any, 0)
		for i := range c.handlers.Apps {
			app := &c.handlers.Apps[i]
			for _, tool := range app.Tools {
				tools = append(tools, map[string]any{
					"app":          app.ID,
					"name":         tool.Name,
					"description":  tool.Description,
					"input_schema": tool.InputSchema,
				})
			}
		}
		c.respond(id, map[string]any{"tools": tools}, nil)

	case "app.tool.call":
		c.serveToolCall(ctx, frame)

	case "ask":
		c.serveAsk(ctx, frame)

	case "ctx.activate":
		var params struct {
			AppID   string `json:"app_id"`
			ScopeID string `json:"scope_id"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		app := c.appByID(params.AppID)
		if app == nil {
			c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("app %q is not declared", params.AppID)})
			return
		}
		bgCtx, cancel := context.WithCancel(context.Background())
		c.mu.Lock()
		if prev, ok := c.backgrounds[params.ScopeID]; ok {
			prev()
		}
		c.backgrounds[params.ScopeID] = cancel
		proxy := &remoteApp{conn: c, scopeID: params.ScopeID, appID: params.AppID, ctx: bgCtx}
		if c.active == nil {
			c.active = make(map[string]*remoteApp)
		}
		c.active[params.ScopeID] = proxy
		c.mu.Unlock()
		if app.OnActivate != nil {
			go app.OnActivate(bgCtx, proxy)
		}
		c.respond(id, map[string]any{}, nil)

	case "ctx.deactivate":
		var params struct {
			AppID   string `json:"app_id"`
			ScopeID string `json:"scope_id"`
		}
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			c.respond(id, nil, invalidParams(err))
			return
		}
		c.mu.Lock()
		cancel := c.backgrounds[params.ScopeID]
		delete(c.backgrounds, params.ScopeID)
		delete(c.active, params.ScopeID)
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		c.respond(id, map[string]any{}, nil)

	case "shutdown":
		c.respond(id, map[string]any{}, nil)
		if c.handlers.Shutdown != nil {
			c.handlers.Shutdown()
		}
		c.fail(fmt.Errorf("plugin shutdown requested"))
		c.stop()

	default:
		c.respond(id, nil, &WireError{Code: CodeMethodNotFound, Message: fmt.Sprintf("unknown method %q", frame.Method)})
	}
}

func (c *conn) runtimeByID(id string) *Runtime {
	for i := range c.handlers.Runtimes {
		if c.handlers.Runtimes[i].ID == id {
			return &c.handlers.Runtimes[i]
		}
	}
	return nil
}

func (c *conn) serveToolCall(ctx context.Context, frame wireFrame) {
	id := *frame.ID
	var params struct {
		AppID   string          `json:"app_id"`
		ScopeID string          `json:"scope_id"`
		Name    string          `json:"name"`
		Input   json.RawMessage `json:"input"`
		Caller  callerWire      `json:"caller"`
	}
	if err := json.Unmarshal(frame.Params, &params); err != nil {
		c.respond(id, nil, invalidParams(err))
		return
	}
	app := c.appByID(params.AppID)
	if app == nil {
		c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("app %q is not declared", params.AppID)})
		return
	}
	var tool *Tool
	for i := range app.Tools {
		if app.Tools[i].Name == params.Name {
			tool = &app.Tools[i]
			break
		}
	}
	if tool == nil {
		c.respond(id, nil, &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("app %q has no tool %q", params.AppID, params.Name)})
		return
	}

	// Tool calls are bounded; callbacks are not. A saturated tool lane
	// rejects the call before any handler code runs.
	select {
	case c.toolLane <- struct{}{}:
	default:
		c.respond(id, nil, WireErrorFrom(ErrBusy))
		return
	}

	callCtx, releaseCall := context.WithCancel(ctx)
	scope := &remoteToolCall{
		remoteApp: remoteApp{conn: c, scopeID: params.ScopeID, appID: params.AppID, ctx: callCtx},
		caller: model.CallerRef{
			SessionID:   params.Caller.SessionID,
			OwnerID:     params.Caller.OwnerID,
			OperationID: params.Caller.OperationID,
		},
		cancel: releaseCall,
	}
	defer func() { <-c.toolLane }()
	defer scope.Release()
	defer func() {
		if r := recover(); r != nil {
			c.respond(id, nil, &WireError{Code: CodeInternalError, Message: fmt.Sprintf("panic: %v", r)})
		}
	}()
	result, err := tool.Handler(ctx, scope, params.Input)
	if err != nil {
		c.respond(id, nil, WireErrorFrom(err))
		return
	}
	c.respond(id, result, nil)
}

func invalidParams(err error) *WireError {
	return &WireError{Code: CodeInvalidParams, Message: fmt.Sprintf("invalid params: %v", err)}
}

// serveAsk delivers one question through the channel App's own transport.
// The gateway treats only an explicit AskError{Dispatched:false} as "the
// question certainly never left"; every other failure is an unknown outcome,
// so Core never clears resources for a question that may have been delivered.
func (c *conn) serveAsk(ctx context.Context, frame wireFrame) {
	id := *frame.ID
	if c.handlers.Ask == nil {
		// Nothing was attempted: a definite "not sent" the gateway can act on.
		c.respond(id, nil, &WireError{Code: CodeMethodNotFound, Message: "this plugin declares no ask handler"})
		return
	}
	var params struct {
		AppID   string           `json:"app_id"`
		Caller  string           `json:"caller"`
		Request model.AskRequest `json:"request"`
	}
	if err := json.Unmarshal(frame.Params, &params); err != nil {
		c.askFailure(id, &model.AskError{Code: "channel_error", Message: fmt.Sprintf("invalid params: %v", err), Dispatched: true})
		return
	}
	app := c.activeApp(params.AppID)
	if app == nil {
		c.askFailure(id, &model.AskError{
			Code:       "channel_unavailable",
			Message:    fmt.Sprintf("app %q has no activated background scope", params.AppID),
			Dispatched: false,
		})
		return
	}
	receipt, err := c.handlers.Ask(ctx, app, params.Caller, params.Request)
	if err != nil {
		var askErr *model.AskError
		if errors.As(err, &askErr) {
			// Only an explicit classification survives; anything else is unknown.
			c.askFailure(id, askErr)
			return
		}
		c.askFailure(id, &model.AskError{Code: "channel_error", Message: err.Error(), Dispatched: true})
		return
	}
	if strings.TrimSpace(receipt.MessageID) == "" {
		// A receipt without a platform message id cannot prove delivery.
		c.askFailure(id, &model.AskError{Code: "invalid_receipt", Message: "ask receipt carries no message id", Dispatched: true})
		return
	}
	c.respond(id, map[string]any{"receipt": receipt}, nil)
}

// askFailure reports one ask failure with its delivery classification.
func (c *conn) askFailure(id int64, askErr *model.AskError) {
	c.respond(id, nil, WireErrorFrom(askErr))
}
