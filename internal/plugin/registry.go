package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// Options configuration for Plugin Registry.
type Options struct {
	DataDir string
}

// Registry manages builtin and external plugins, implementing model.Catalog.
// It caches compiled schemas so directory and validation queries never recompile
// or issue plugin RPCs.
type Registry struct {
	dataDir string

	mu             sync.RWMutex
	compiled       map[string]*CompiledApp // authoritative, pre-compiled catalog
	hosts          map[string]*ExternalPluginHost
	installedPaths []string
}

// StateFile represents the persisted state in DataDir.
type StateFile struct {
	InstalledPaths []string        `json:"installed_paths"`
	EnabledStates  map[string]bool `json:"enabled_states"`
}

// New creates and initializes a Registry, compiling and caching all app schemas once.
func New(ctx context.Context, opts Options) (*Registry, error) {
	reg := &Registry{
		dataDir:  opts.DataDir,
		compiled: make(map[string]*CompiledApp),
		hosts:    make(map[string]*ExternalPluginHost),
	}

	builtins, err := BuildBuiltinApps()
	if err != nil {
		return nil, fmt.Errorf("build builtin apps: %w", err)
	}
	for _, c := range builtins {
		reg.compiled[c.App.ID] = c
	}

	gh, err := BuildGitHubApp()
	if err != nil {
		return nil, fmt.Errorf("build github app: %w", err)
	}
	reg.compiled[gh.App.ID] = gh

	ln, err := BuildLinearApp()
	if err != nil {
		return nil, fmt.Errorf("build linear app: %w", err)
	}
	reg.compiled[ln.App.ID] = ln

	if opts.DataDir != "" {
		if err := os.MkdirAll(opts.DataDir, 0755); err != nil {
			return nil, fmt.Errorf("create data dir: %w", err)
		}

		statePath := filepath.Join(opts.DataDir, "plugins.json")
		raw, err := os.ReadFile(statePath)
		switch {
		case err == nil:
			var state StateFile
			if err := json.Unmarshal(raw, &state); err != nil {
				return nil, fmt.Errorf("parse plugin state: %w", err)
			}
			if err := reg.restoreLocked(ctx, state); err != nil {
				return nil, err
			}
		case os.IsNotExist(err):
			// fresh data dir
		default:
			return nil, fmt.Errorf("read plugin state: %w", err)
		}
	}

	return reg, nil
}

// restoreLocked reloads previously installed plugins without failing startup on a
// single unreadable plugin; broken entries are reported through PluginInfo.Error.
func (r *Registry) restoreLocked(ctx context.Context, state StateFile) error {
	for _, p := range state.InstalledPaths {
		host, err := NewExternalPluginHost(p)
		if err != nil {
			continue
		}

		if en, ok := state.EnabledStates[host.manifest.ID]; ok {
			host.enabled = en
		}

		if err := r.cacheHostApps(host); err != nil {
			host.mu.Lock()
			host.lastErr = err.Error()
			host.mu.Unlock()
		} else if host.enabled {
			if err := host.Start(ctx); err != nil {
				host.mu.Lock()
				host.lastErr = err.Error()
				host.mu.Unlock()
			}
		}

		r.hosts[host.manifest.ID] = host
		r.installedPaths = append(r.installedPaths, p)
	}
	return nil
}

// cacheHostApps compiles and caches every app declared by a host.
func (r *Registry) cacheHostApps(host *ExternalPluginHost) error {
	apps := host.CachedApps()
	for _, app := range apps {
		compiled, err := CompileApp(app)
		if err != nil {
			return fmt.Errorf("plugin %q app %q: %w", host.manifest.ID, app.ID, err)
		}
		compiled.App.Enabled = host.enabled
		r.compiled[app.ID] = compiled
	}
	return nil
}

// Close gracefully terminates all running external plugin hosts.
func (r *Registry) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var firstErr error
	for _, h := range r.hosts {
		if err := h.Stop(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Apps returns the cached catalog, including disabled and uninstalled app schemas.
func (r *Registry) Apps() []model.App {
	r.mu.RLock()
	defer r.mu.RUnlock()

	apps := make([]model.App, 0, len(r.compiled))
	for _, c := range r.compiled {
		apps = append(apps, c.App)
	}
	return apps
}

// Compiled returns the compiled app for a known id.
func (r *Registry) Compiled(appID string) (*CompiledApp, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.compiled[appID]
	return c, ok
}

// Validate checks conditions against the cached compiled schema of an enabled app.
func (r *Registry) Validate(appID string, conditions []model.Condition) error {
	r.mu.RLock()
	defer r.mu.RUnlock()

	c, ok := r.compiled[appID]
	if !ok {
		return fmt.Errorf("unknown app: %q", appID)
	}
	if !c.App.Enabled {
		return fmt.Errorf("app %q is disabled", appID)
	}

	return ValidateCompiledConditions(c, conditions)
}

// ValidateEvent validates a full Event envelope against the app root schema,
// enforcing per-event-type branch constraints declared in the schema.
func (r *Registry) ValidateEvent(appID string, event model.Event) error {
	r.mu.RLock()
	defer r.mu.RUnlock()

	c, ok := r.compiled[appID]
	if !ok {
		return fmt.Errorf("unknown app: %q", appID)
	}
	if !c.App.Enabled {
		return fmt.Errorf("app %q is disabled", appID)
	}
	return c.RootSchema.Validate(BuildEventInstance(event))
}

// ExpandTemplate validates template parameters and returns the expanded, validated
// conditions. Missing and undeclared parameters are rejected. This is the shared
// contract used by amg_validate and by configuration parsing.
func (r *Registry) ExpandTemplate(appID, templateID string, parameters map[string]json.RawMessage) ([]model.Condition, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	c, ok := r.compiled[appID]
	if !ok {
		return nil, fmt.Errorf("unknown app: %q", appID)
	}
	if !c.App.Enabled {
		return nil, fmt.Errorf("app %q is disabled", appID)
	}
	return ExpandTemplateCompiled(c, templateID, parameters)
}

// Normalize processes event summaries, dedup keys, and merge keys for enabled apps only.
func (r *Registry) Normalize(appID string, event model.Event) (model.Event, error) {
	r.mu.RLock()
	c, ok := r.compiled[appID]
	host := r.hosts
	r.mu.RUnlock()

	if !ok {
		return event, fmt.Errorf("unknown app: %q", appID)
	}
	if !c.App.Enabled {
		return event, fmt.Errorf("app %q is disabled", appID)
	}

	switch appID {
	case "agent_message", "webhook":
		return NormalizeBuiltinEvent(appID, event)
	case "github":
		return NormalizeGitHub(event)
	case "linear":
		return NormalizeLinear(event)
	}

	if h, ok := host[c.App.PluginID]; ok && h.enabled {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return h.Normalize(ctx, appID, event)
	}

	event.AppID = appID
	if event.Summary.Title == "" {
		event.Summary.Title = TruncateRunes(c.App.Name, MaxTitleRunes)
	} else {
		event.Summary.Title = TruncateRunes(event.Summary.Title, MaxTitleRunes)
	}
	if event.Summary.Body == "" {
		event.Summary.Body = TruncateRunes(string(event.Data), MaxBodyRunes)
	} else {
		event.Summary.Body = TruncateRunes(event.Summary.Body, MaxBodyRunes)
	}
	return event, nil
}

// Recognize identifies an incoming payload; unmatched payloads fall back to the webhook app.
func (r *Registry) Recognize(ctx context.Context, headers map[string]string, body json.RawMessage) (model.Event, error) {
	r.mu.RLock()
	ghEnabled := r.compiled["github"] != nil && r.compiled["github"].App.Enabled
	lnEnabled := r.compiled["linear"] != nil && r.compiled["linear"].App.Enabled
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.enabled {
			hosts = append(hosts, h)
		}
	}
	r.mu.RUnlock()

	if ghEnabled {
		if ev, recognized := RecognizeGitHub(headers, body); recognized {
			return *ev, nil
		}
	}
	if lnEnabled {
		if ev, recognized := RecognizeLinear(headers, body); recognized {
			return *ev, nil
		}
	}
	for _, h := range hosts {
		ev, recognized, err := h.Recognize(ctx, headers, body)
		if err == nil && recognized && ev != nil {
			return *ev, nil
		}
	}

	now := time.Now().UTC()
	fallback := model.Event{
		AppID:      "webhook",
		Type:       "webhook.received",
		OccurredAt: now,
		ReceivedAt: now,
		Data:       body,
		Source: model.Source{
			Platform: "webhook",
			Verified: false,
			Headers:  headers,
		},
	}
	return NormalizeBuiltinEvent("webhook", fallback)
}

// Dispatch invokes downstream behaviors. Trigger points are "subscription_match" or
// "notification"; silent (subscription_match) events dispatch without notifications.
// A failing behavior is isolated: it never blocks other behaviors.
func (r *Registry) Dispatch(ctx context.Context, event model.BehaviorEvent) error {
	r.mu.RLock()
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.enabled {
			hosts = append(hosts, h)
		}
	}
	r.mu.RUnlock()

	if len(event.BehaviorIDs) == 0 {
		return nil
	}

	wanted := make(map[string]bool, len(event.BehaviorIDs))
	for _, b := range event.BehaviorIDs {
		wanted[b] = true
	}

	var firstErr error
	for _, h := range hosts {
		matched := false
		for _, b := range h.manifest.Behaviors {
			if wanted[b] {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		if err := h.Dispatch(ctx, event); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Install loads an external plugin, requiring a valid schema per app and unique ids.
func (r *Registry) Install(ctx context.Context, path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	host, err := NewExternalPluginHost(path)
	if err != nil {
		return fmt.Errorf("load plugin from %s: %w", path, err)
	}
	if _, exists := r.hosts[host.manifest.ID]; exists {
		return fmt.Errorf("plugin %q is already installed", host.manifest.ID)
	}

	pending := make(map[string]*CompiledApp)
	for _, app := range host.CachedApps() {
		if _, exists := r.compiled[app.ID]; exists {
			return fmt.Errorf("app id collision: %q is already registered", app.ID)
		}
		if _, exists := pending[app.ID]; exists {
			return fmt.Errorf("plugin %q declares app %q twice", host.manifest.ID, app.ID)
		}
		compiled, err := CompileApp(app)
		if err != nil {
			return fmt.Errorf("plugin %q app %q: %w", host.manifest.ID, app.ID, err)
		}
		pending[app.ID] = compiled
	}

	if err := host.Start(ctx); err != nil {
		return fmt.Errorf("start plugin %s: %w", host.manifest.ID, err)
	}

	for id, compiled := range pending {
		compiled.App.Enabled = host.enabled
		r.compiled[id] = compiled
	}
	r.hosts[host.manifest.ID] = host
	r.installedPaths = append(r.installedPaths, path)

	if err := r.saveStateLocked(); err != nil {
		return fmt.Errorf("save state after install: %w", err)
	}
	return nil
}

// SetEnabled toggles a plugin or a builtin app. Disabling stops future dispatch
// while historical schemas remain cached for read-only Pad queries.
func (r *Registry) SetEnabled(ctx context.Context, id string, enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Builtin or already-cached app id (no host).
	if c, ok := r.compiled[id]; ok {
		if _, isHost := r.hosts[id]; !isHost {
			c.App.Enabled = enabled
			return r.saveStateLocked()
		}
	}

	host, ok := r.hosts[id]
	if !ok {
		return fmt.Errorf("plugin %q not found", id)
	}

	host.mu.Lock()
	host.enabled = enabled
	host.mu.Unlock()

	if enabled {
		if err := host.Start(ctx); err != nil {
			return fmt.Errorf("enable plugin %s: %w", id, err)
		}
	} else {
		_ = host.Stop()
	}

	for _, app := range host.CachedApps() {
		if c, ok := r.compiled[app.ID]; ok {
			c.App.Enabled = enabled
		}
	}
	return r.saveStateLocked()
}

// Uninstall terminates a plugin while retaining its app schemas as disabled
// so historical events stay readable in the Pad.
func (r *Registry) Uninstall(ctx context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	host, ok := r.hosts[id]
	if !ok {
		return fmt.Errorf("plugin %q not found", id)
	}

	_ = host.Stop()
	delete(r.hosts, id)

	for _, app := range host.CachedApps() {
		if c, ok := r.compiled[app.ID]; ok {
			c.App.Enabled = false
		}
	}

	kept := r.installedPaths[:0]
	for _, p := range r.installedPaths {
		if !containsPluginID(p, id) {
			kept = append(kept, p)
		}
	}
	r.installedPaths = kept

	return r.saveStateLocked()
}

// Plugins returns snapshot info of all plugins.
func (r *Registry) Plugins() []model.PluginInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var builtinApps []model.App
	for _, c := range r.compiled {
		if c.App.PluginID == "builtin" || c.App.PluginID == "github" || c.App.PluginID == "linear" {
			builtinApps = append(builtinApps, c.App)
		}
	}

	list := []model.PluginInfo{{
		ID:              "builtin",
		Name:            "Built-in Apps",
		Version:         "1.0.0",
		ProtocolVersion: SupportedProtocolVersion,
		Enabled:         true,
		Apps:            builtinApps,
	}}

	for _, h := range r.hosts {
		list = append(list, h.Info())
	}
	return list
}

func (r *Registry) saveStateLocked() error {
	if r.dataDir == "" {
		return nil
	}
	state := StateFile{
		InstalledPaths: r.installedPaths,
		EnabledStates:  make(map[string]bool),
	}
	for id, app := range r.compiled {
		state.EnabledStates[id] = app.App.Enabled
	}

	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	return os.WriteFile(filepath.Join(r.dataDir, "plugins.json"), data, 0644)
}

func containsPluginID(path, id string) bool {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var m Manifest
	if json.Unmarshal(raw, &m) != nil {
		return false
	}
	return m.ID == id
}
