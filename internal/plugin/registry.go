package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/internal/taskapp"
	"github.com/arcadia/amg/internal/timerapp"
	"github.com/arcadia/amg/pkg/model"
)

// sessionProfileResolver is the read-only Core capability the host binds so the
// built-in Inbox App can resolve an exact profile tuple. No other App receives
// it, and it never creates or changes a Session.
type sessionProfileResolver interface {
	SessionProfile(ctx context.Context, sessionID string) (model.SessionProfile, bool, error)
}

// Options configuration for Plugin Registry.
type Options struct {
	DataDir string
	// ReservedToolNames are the built-in tool names no external App may take.
	// They come from the single catalog definition the API serves, so a plugin
	// can never shadow a tool the gateway already answers itself.
	ReservedToolNames []string
	// Vault is Core's credential store. It is optional so a registry can be composed
	// without one, but a plugin that declares credentials then refuses to start
	// instead of running without its secrets.
	Vault model.VaultAccess
}

// Registry manages builtin and external plugins, implementing model.Catalog.
// It caches compiled schemas so directory and validation queries never recompile
// or issue plugin RPCs.
type Registry struct {
	dataDir        string
	vault          model.VaultAccess
	mu             sync.RWMutex
	compiled       map[string]*CompiledApp // authoritative, pre-compiled catalog
	hosts          map[string]*ExternalPluginHost
	installedPaths []string
	// inbox is the Inbox App's own instance store. It lives here because the App
	// owns its instances, addresses and tokens, and because no external plugin may
	// claim the inbox app id.
	inbox *InboxStore
	// profileResolver resolves one registered Session's immutable profile tuple.
	// Core binds it at Activate; before that no Inbox binding can be decided.
	profileResolver sessionProfileResolver
	// timer is the Timer App's own domain. It lives here for the same reason
	// inbox does: the App owns its records, and no external plugin may claim the
	// timer app id.
	timer *timerapp.App
	// tasks is the Task App's own domain. It lives here for the same reason timer
	// does: the App owns its aggregate record, and no external plugin may claim the
	// task app id.
	tasks *taskapp.App

	// closed is set once Close has begun. A registry never publishes a host
	// afterwards, so a child started by an install that raced the shutdown is
	// stopped by that install instead of outliving the registry.
	closed bool

	// unavailable names installed hosts whose declarations were rejected. Such a
	// host is retained so the state file and the plugin list stay truthful, but it
	// never reserves an execution-target id: a rejected claim must not block the
	// plugin that legitimately owns the id.
	unavailable map[string]bool

	// unrestored holds the persisted state of installed paths whose manifest could
	// not be read at startup. Those paths stay installed and their enabled bits are
	// carried forward verbatim: without a readable manifest their ids cannot be
	// reattributed, and dropping them would silently re-enable a plugin the user had
	// disabled.
	unrestored *StateFile

	// provider is the authoritative App scope provider, bound by Activate once
	// Core exists. Before it is bound no external tool routes and no background
	// scope is activated: a metadata handshake alone never grants write
	// authority.
	provider model.AppScopeProvider

	// externalTools holds the tools external Apps declared, keyed by App id. It
	// is replaced whenever a host activates, so a re-install never serves a
	// stale definition.
	externalTools map[string][]model.AppToolDefinition

	// reservedTools are the built-in tool names external Apps may not claim.
	reservedTools map[string]bool

	pollCtx    context.Context
	pollCancel context.CancelFunc
	pollWg     sync.WaitGroup

	// runtimeOwner is the single ownership authority once a Hub runtime
	// directory is wired. Without one the registry keeps its local-only
	// collision check for the host-side export view.
	runtimeOwner runtime.Owner
}

// StateFile represents the persisted state in DataDir.
type StateFile struct {
	InstalledPaths []string        `json:"installed_paths"`
	EnabledStates  map[string]bool `json:"enabled_states"`
	// PluginEnabledStates persists each plugin's own enabled bit under its plugin
	// id. App entries in EnabledStates are keyed by app id, which never covers a
	// plugin that declares no apps: without this field a runtime-only plugin
	// disabled through the CLI or API would resume enabled after a restart.
	PluginEnabledStates map[string]bool `json:"plugin_enabled_states,omitempty"`
}

// New creates and initializes a Registry, compiling and caching all app schemas once.
func New(ctx context.Context, opts Options) (*Registry, error) {
	reg := &Registry{
		dataDir:       opts.DataDir,
		vault:         opts.Vault,
		compiled:      make(map[string]*CompiledApp),
		hosts:         make(map[string]*ExternalPluginHost),
		unavailable:   make(map[string]bool),
		externalTools: make(map[string][]model.AppToolDefinition),
		reservedTools: reservedToolSet(opts.ReservedToolNames),
	}
	// A vault that leaves the ready state must stop every child that still holds
	// values resolved from it. Registering here covers the restore path below,
	// which starts hosts during startup: a vault that was already sealed runs the
	// listener immediately, so nothing ever spawns from an untrusted store.
	if notifier, ok := opts.Vault.(interface{ OnSeal(func()) }); ok {
		notifier.OnSeal(func() { reg.stopProcessesHoldingVaultValues() })
	}

	builtins, err := BuildBuiltinApps()
	if err != nil {
		return nil, fmt.Errorf("build builtin apps: %w", err)
	}
	for _, c := range builtins {
		reg.compiled[c.App.ID] = c
	}

	inboxStore, err := newInboxStore(opts.DataDir)
	if err != nil {
		return nil, err
	}
	reg.inbox = inboxStore

	inboxApp, err := BuildInboxApp()
	if err != nil {
		return nil, fmt.Errorf("build inbox app: %w", err)
	}
	reg.compiled[inboxApp.App.ID] = inboxApp

	reg.timer = timerapp.New()
	timerApp, err := BuildTimerApp()
	if err != nil {
		return nil, fmt.Errorf("build timer app: %w", err)
	}
	reg.compiled[timerApp.App.ID] = timerApp

	reg.tasks = taskapp.New(nil, taskapp.DefaultOptions())
	taskApp, err := BuildTaskApp()
	if err != nil {
		return nil, fmt.Errorf("build task app: %w", err)
	}
	reg.compiled[taskApp.App.ID] = taskApp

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
				// A host restored before the failure is stopped: startup never
				// leaves a plugin process behind for a Registry that is discarded.
				_ = reg.Close()
				return nil, err
			}
		case os.IsNotExist(err):
			// fresh data dir
		default:
			return nil, fmt.Errorf("read plugin state: %w", err)
		}
	}
	// Runtime status probing belongs to the runtime directory, which owns the
	// one routable list and probes every claim it holds — local or remote.
	// A registry without a directory performs no probing at all: the host-side
	// export view answers the Hub's own runtime.status commands.

	return reg, nil
}

// restoreLocked reloads previously installed plugins without failing startup on a
// single unreadable plugin; broken or conflicting entries are reported through
// PluginInfo.Error. Restoration applies the same ownership validation as an
// installation, so a manifest that now claims a builtin App id or an execution
// target another installed plugin owns is kept unavailable instead of overwriting
// the live catalog entry.
func (r *Registry) restoreLocked(ctx context.Context, state StateFile) error {
	for _, p := range state.InstalledPaths {
		host, err := NewExternalPluginHost(p)
		if err != nil {
			// An unreadable manifest is not an uninstall: the path stays installed and
			// the enabled record it was stored with is carried forward, so a later
			// start that can read the manifest recovers the same plugin instead of
			// finding it silently forgotten.
			r.retainUnrestored(p, state)
			continue
		}

		if en, ok := state.PluginEnabledStates[host.manifest.ID]; ok {
			host.setEnabled(en)
		} else if en, ok := state.EnabledStates[host.manifest.ID]; ok {
			host.setEnabled(en)
		}

		r.mu.Lock()
		if _, exists := r.hosts[host.manifest.ID]; exists {
			r.mu.Unlock()
			continue
		}
		pending, prepErr := r.prepareAppsLocked(host)
		r.mu.Unlock()

		if prepErr != nil {
			// The host is retained as installed so the state file stays truthful, but
			// it is disabled and its declarations are never published.
			r.retainUnavailable(host, p, prepErr)
			continue
		}

		// The child is started before the catalog is published: the initialize
		// handshake replaces the manifest declarations, and only the final
		// declarations may become the catalog entry. This is the same
		// convergence point an install uses.
		var startErr error
		var demoteCause error
		if host.isEnabled() {
			if err := host.Start(ctx); err != nil {
				host.recordErr(err)
				startErr = err
			} else if err := r.revalidateRuntimeOwnership(host); err != nil {
				// The runtime claim is refused, but the App directory is still
				// this plugin's history: it must be published (disabled) so
				// retained events stay readable, and the host must not stay
				// routable. Stopping the child is the demotion.
				_ = host.Stop()
				host.setEnabled(false)
				demoteCause = err
			}
		}

		// A demoted host publishes its App directory without re-claiming the
		// refused runtime id; the demotion below marks it unavailable.
		if err := r.commitHostLockedWith(host, pending, p, demoteCause != nil); err != nil {
			// A manifest that was read but could not be published is still an
			// installed plugin, so its path is recorded too; dropping it here would
			// lose the plugin on the next start. The child, if it was started, is
			// released so a failed restore leaves no orphan process behind.
			_ = host.Stop()
			r.retainUnavailable(host, p, err)
			continue
		}
		if demoteCause != nil {
			r.demoteUnavailable(host, demoteCause)
			continue
		}
		if startErr != nil || !host.isEnabled() {
			continue
		}
		r.activateHost(host)
	}

	// One final write keeps the state file truthful about everything that was
	// retained, including a host kept installed but unavailable.
	if len(state.InstalledPaths) > 0 {
		r.mu.Lock()
		err := r.saveStateLocked()
		r.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// retainUnrestored keeps the record of an installed path whose manifest could not
// be read. The plugin id is unknown without the manifest, so the persisted enabled
// bits are carried forward verbatim and the path stays installed: a later start that
// can read the manifest recovers the same plugin and the same state.
func (r *Registry) retainUnrestored(path string, state StateFile) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.unrestored == nil {
		r.unrestored = &state
	}
	r.installedPaths = append(r.installedPaths, path)
}

// retainUnavailable keeps a host that was never published: its path stays installed
// and it stays listed with its error, but it is disabled, publishes nothing and
// reserves no execution-target id. A host this registry already published is left
// alone: a failure after the publish does not revoke declarations it accepted.
func (r *Registry) retainUnavailable(host *ExternalPluginHost, path string, cause error) {
	host.setEnabled(false)
	host.recordErr(cause)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.hosts[host.manifest.ID]; exists {
		return
	}
	r.hosts[host.manifest.ID] = host
	r.installedPaths = append(r.installedPaths, path)
	r.unavailable[host.manifest.ID] = true
}

// demoteUnavailable revokes a host whose final claims cannot be honored: every App
// entry it published goes back to disabled history and it stops reserving runtime
// ids, so a rejected claimant can neither hide nor steal the id of the plugin that
// legitimately owns it. The host is kept as installed so the state file, the plugin
// list and its recorded error stay truthful.
func (r *Registry) demoteUnavailable(host *ExternalPluginHost, cause error) {
	host.setEnabled(false)
	host.recordErr(cause)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releaseRuntimeOwnershipLocked(host.manifest.ID)
	r.unavailable[host.manifest.ID] = true
	for _, c := range r.compiled {
		if c.App.PluginID == host.manifest.ID {
			c.App.Enabled = false
		}
	}
	if err := r.saveStateLocked(); err != nil {
		host.recordErr(err)
	}
}

// revalidateRuntimeOwnership re-checks a started host's execution targets after
// the initialize handshake replaced its declarations. The claim an install
// publishes before starting is only final afterwards, and a claim the handshake
// introduces must never become routable.
func (r *Registry) revalidateRuntimeOwnership(host *ExternalPluginHost) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.claimRuntimeOwnershipLocked(host)
}

// Close terminates all running external plugin hosts. Children are stopped
// outside the catalog lock so shutdown cannot stall readers.
func (r *Registry) Close() error {
	r.mu.Lock()
	// The close is recorded before the snapshot: an install that publishes after
	// this point would otherwise add a live child to a registry that Close has
	// already finished with, leaving that child running with nobody to stop it.
	r.closed = true
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		hosts = append(hosts, h)
	}
	r.mu.Unlock()

	var firstErr error
	for _, h := range hosts {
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
		apps = append(apps, r.appWithResources(c.App))
	}
	sort.Slice(apps, func(i, j int) bool { return apps[i].ID < apps[j].ID })
	return apps
}

// Compiled returns the compiled app for a known id.
func (r *Registry) Compiled(appID string) (*CompiledApp, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c, ok := r.compiled[appID]
	return c, ok
}

// Inbox exposes the Inbox App's own instance store, so core authorization and the
// App's tools read one authoritative record and never a second copy of it.
func (r *Registry) Inbox() *InboxStore { return r.inbox }

// appWithResources returns one app record carrying the public resources of the app
// that owns them. The stored catalog entry itself is never mutated, so a listing
// cannot accumulate state and a read cannot race a creation.
func (r *Registry) appWithResources(app model.App) model.App {
	if app.ID == InboxAppID && r.inbox != nil {
		app.Resources = r.inbox.Resources()
	}
	return app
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

// SetRuntimeOwner wires the single ownership authority. Hosts restored before
// the owner was set claim here too, in deterministic id order, so a refused
// claimant never outranks a legitimate owner. A host already marked unavailable
// is skipped: its declarations were refused, so it re-claims nothing. A plugin
// whose ids conflict with a persisted remote owner is demoted instead of being
// published. A registry left without an owner keeps its local-only collision
// check for the host-side export view.
func (r *Registry) SetRuntimeOwner(owner runtime.Owner) {
	r.mu.Lock()
	r.runtimeOwner = owner
	ids := make([]string, 0, len(r.hosts))
	for id := range r.hosts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	hosts := make([]*ExternalPluginHost, 0, len(ids))
	for _, id := range ids {
		// A host already refused keeps its declaration out of the directory: it
		// never published a claim, so it must not re-claim here and steal an id a
		// legitimate owner holds.
		if r.unavailable[id] {
			continue
		}
		hosts = append(hosts, r.hosts[id])
	}
	r.mu.Unlock()

	for _, h := range hosts {
		r.mu.RLock()
		err := r.claimRuntimeOwnershipLocked(h)
		r.mu.RUnlock()
		if err != nil {
			r.demoteUnavailable(h, err)
		}
	}
}

// RuntimeHost is one installed, enabled plugin host together with the execution
// targets it declares. It is the host-side export view: a reverse host
// publishes exactly these targets to its Hub and nothing else.
type RuntimeHost struct {
	PluginID string
	Specs    []model.RuntimeSpec
	Runtime  runtime.PluginRuntime
}

// RuntimeHosts returns the installed, enabled plugin hosts and the execution
// targets they declare. It performs no I/O and never routes: routing belongs to
// the runtime directory.
func (r *Registry) RuntimeHosts() []RuntimeHost {
	r.mu.RLock()
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.isEnabled() {
			hosts = append(hosts, h)
		}
	}
	r.mu.RUnlock()
	sort.Slice(hosts, func(i, j int) bool { return hosts[i].manifest.ID < hosts[j].manifest.ID })
	out := make([]RuntimeHost, 0, len(hosts))
	for _, h := range hosts {
		out = append(out, RuntimeHost{PluginID: h.manifest.ID, Specs: h.DeclaredRuntimes(), Runtime: h})
	}
	return out
}

// claimRuntimeOwnershipLocked publishes one host's declarations to the
// ownership authority. The caller holds r.mu; a rejected claim is returned so
// the caller keeps the host unavailable instead of making refused ids routable.
func (r *Registry) claimRuntimeOwnershipLocked(host *ExternalPluginHost) error {
	if r.runtimeOwner == nil {
		return r.runtimeConflictLocked(host)
	}
	claims := make([]runtime.Claim, 0)
	for _, spec := range host.DeclaredRuntimes() {
		if strings.TrimSpace(spec.ID) == "" {
			return fmt.Errorf("plugin %q declares a runtime without an id", host.manifest.ID)
		}
		claims = append(claims, runtime.Claim{Spec: spec, Backend: host})
	}
	return r.runtimeOwner.ClaimLocal(host.manifest.ID, claims)
}

// releaseRuntimeOwnershipLocked frees a local plugin's claims when it is
// uninstalled or demoted. Disabling keeps them: an id outlives the enabled bit.
func (r *Registry) releaseRuntimeOwnershipLocked(pluginID string) {
	if r.runtimeOwner != nil {
		r.runtimeOwner.ReleaseLocal(pluginID)
	}
}

// AuthorizeApp verifies whether a requested operation on an App is authorized.
// Disabling an App stops future processing only: the retained history the App
// already produced stays readable, openly for a public App and only with its own
// valid credential for a protected one, while publishing and subscribing are
// refused.
func (r *Registry) AuthorizeApp(ctx context.Context, req model.AppAccessRequest) (model.AppAccessScope, error) {
	// A retired builtin App (agent_message, webhook) has no catalog entry and no
	// work surface: publication, subscription and normalization stay refused.
	// Its stored events remain readable historical facts, so a read gets a
	// read-only grant here. This is the whole retired-App policy: an archive
	// label at the authorization boundary, never a compiled or publishable App.
	if isRetiredBuiltinApp(req.App) {
		if req.Operation == "read" {
			return model.AppAccessScope{App: req.App, Unrestricted: true, Retained: true}, nil
		}
		return model.AppAccessScope{}, fmt.Errorf("app %q was retired by the FAC-23 cutover: %w", req.App, model.ErrForbidden)
	}
	r.mu.RLock()
	compiled, ok := r.compiled[req.App]
	r.mu.RUnlock()
	if !ok {
		return model.AppAccessScope{}, fmt.Errorf("unknown app %q: %w", req.App, model.ErrForbidden)
	}
	// A disabled App is closed to new work, not to the record it already holds: the
	// read operation keeps its own authorization path below instead of failing here.
	if !compiled.App.Enabled && req.Operation != "read" {
		return model.AppAccessScope{}, fmt.Errorf("app %q is disabled: %w", req.App, model.ErrForbidden)
	}

	if !compiled.App.Protected {
		return model.AppAccessScope{
			App:          req.App,
			Unrestricted: true,
		}, nil
	}

	if req.App != InboxAppID || r.inbox == nil {
		return model.AppAccessScope{}, fmt.Errorf("protected app %q has no authorizer: %w", req.App, model.ErrForbidden)
	}

	access := model.AccessContextFrom(ctx)

	switch req.Operation {
	case "subscribe":
		// A named Inbox is subscribed only with its own token. A legacy_unbound
		// Inbox binds its exact profile on the first valid subscription that
		// carries a complete registered tuple; a read never binds.
		token := strings.TrimSpace(access.Token)
		if token == "" {
			return model.AppAccessScope{}, model.ErrUnauthorized
		}
		targetInboxID, err := namedInboxTarget(req)
		if err != nil {
			return model.AppAccessScope{}, err
		}
		instance, ok := r.inbox.ResourceByID(targetInboxID)
		if !ok {
			return model.AppAccessScope{}, fmt.Errorf("unknown inbox %q: %w", targetInboxID, model.ErrForbidden)
		}
		if instance.Status == AppResourceStatusClosed {
			return model.AppAccessScope{}, fmt.Errorf("inbox %q is closed: %w", targetInboxID, model.ErrForbidden)
		}
		if !r.inbox.AuthorizeInboxToken(instance.ID, token) {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		record, _ := r.inbox.Binding(instance.ID)
		profile := profileFromCaller(req.Caller)
		if record.Bound {
			if !r.profileMatchesCaller(record, req.Caller) {
				return model.AppAccessScope{}, fmt.Errorf("inbox %q belongs to another profile: %w", instance.ID, model.ErrForbidden)
			}
		} else {
			if !profile.Complete() {
				return model.AppAccessScope{}, fmt.Errorf("inbox %q is legacy_unbound; a subscription needs a complete owner/Harness/workspace profile: %w", instance.ID, model.ErrForbidden)
			}
			if _, _, err := r.inbox.BindProfile(instance.ID, profile); err != nil {
				return model.AppAccessScope{}, fmt.Errorf("failed to bind inbox %q: %w", instance.ID, err)
			}
			record, _ = r.inbox.Binding(instance.ID)
		}
		return model.AppAccessScope{
			App:         InboxAppID,
			Channels:    []string{instance.Channel},
			Retained:    true,
			BindInboxID: instance.ID,
			BindProfile: model.NewSessionProfile(record.Inbox.OwnerID, record.Harness, record.Workspace),
		}, nil

	case "read":
		// A named Inbox read requires both its token and, once bound, the exact
		// profile tuple. A legacy_unbound Inbox keeps token-only retained-history
		// access to what it already holds.
		if model.IsDefaultAddress(req.Channel) {
			// A retired default address is readable only from the pre-cutover history
			// the caller is entitled to: its own materialized legacy grant, or the
			// owner relation Core resolved for a sibling session of the same stable
			// owner. The relation used to authorize that history before the cutover,
			// and the cutover never narrowed an existing read.
			if !containsString(req.Caller.LegacyReadChannels, req.Channel) && !req.SameOwnerSessionChannel {
				return model.AppAccessScope{}, fmt.Errorf("default address %q was retired by the Inbox cutover: %w", req.Channel, model.ErrForbidden)
			}
			return model.AppAccessScope{App: InboxAppID, Channels: []string{req.Channel}, Retained: true}, nil
		}
		token := strings.TrimSpace(access.Token)
		if req.Channel == "" && token == "" {
			// A retained listing names no channel, so neither the token of one named
			// Inbox nor a single address describes what it may enumerate. Without a
			// token its whole authority is the legacy history the cutover preserved:
			// the caller's materialized default-address grants plus the same-owner
			// session relation, both of which Core evaluates over the events it lists.
			// A grant is also the proof that this owner had pre-cutover Inbox routing
			// at all, so a freshly registered identity with no history gets no
			// relation and is refused exactly like a missing credential.
			grants := req.Caller.LegacyReadChannels
			relation := model.SameOwnerSessions{}
			if len(grants) > 0 && req.Caller.Registered && req.Caller.OwnerID != "" {
				relation = model.SameOwnerSessions{Owner: req.Caller.OwnerID, Caller: req.Caller.SessionID}
			}
			if len(grants) == 0 && relation.Owner == "" {
				// No credential and no preserved history: this is the same missing
				// credential the named-Inbox read reports, not a refusal of one.
				return model.AppAccessScope{}, model.ErrUnauthorized
			}
			return model.AppAccessScope{
				App:               InboxAppID,
				Channels:          grants,
				SameOwnerSessions: relation,
				Retained:          true,
			}, nil
		}

		if token == "" {
			return model.AppAccessScope{}, model.ErrUnauthorized
		}
		instance, ok := r.inbox.ResourceByToken(token)
		if !ok {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		if req.Channel != "" && req.Channel != instance.Channel {
			return model.AppAccessScope{}, model.ErrForbidden
		}
		for _, cond := range req.Filters {
			id, found, err := inboxIDConditionValue(cond)
			if err != nil {
				return model.AppAccessScope{}, err
			}
			if found && id != instance.ID {
				return model.AppAccessScope{}, model.ErrForbidden
			}
		}
		record, _ := r.inbox.Binding(instance.ID)
		if record.Bound {
			if !r.profileMatchesCaller(record, req.Caller) {
				return model.AppAccessScope{}, fmt.Errorf("inbox %q belongs to another profile: %w", instance.ID, model.ErrForbidden)
			}
			return model.AppAccessScope{
				App:         InboxAppID,
				Channels:    []string{instance.Channel},
				Retained:    true,
				BindInboxID: instance.ID,
				BindProfile: model.NewSessionProfile(record.Inbox.OwnerID, record.Harness, record.Workspace),
			}, nil
		}
		return model.AppAccessScope{App: InboxAppID, Channels: []string{instance.Channel}, Retained: true}, nil

	case "publish":
		// Publishing to a named Inbox is address-based one-way delivery: it grants
		// no read access and requires no token. A legacy_unbound Inbox refuses new
		// publication; default addresses are retired.
		if model.IsDefaultAddress(req.Channel) {
			return model.AppAccessScope{}, fmt.Errorf("default Inbox address %q was retired: publish to a named inbox.<id> instead: %w", req.Channel, model.ErrForbidden)
		}
		instance, ok := namedInboxPublishTarget(r, req)
		if !ok {
			return model.AppAccessScope{}, fmt.Errorf("target does not resolve to a named Inbox: %w", model.ErrForbidden)
		}
		if instance.Status == AppResourceStatusClosed {
			return model.AppAccessScope{}, fmt.Errorf("inbox %q is closed: %w", instance.ID, model.ErrForbidden)
		}
		record, _ := r.inbox.Binding(instance.ID)
		if !record.Bound {
			return model.AppAccessScope{}, fmt.Errorf("inbox %q is legacy_unbound; publication requires a bound profile: %w", instance.ID, model.ErrForbidden)
		}
		return model.AppAccessScope{App: InboxAppID, Channels: []string{instance.Channel}}, nil

	default:
		return model.AppAccessScope{}, fmt.Errorf("unsupported app operation %q: %w", req.Operation, model.ErrForbidden)
	}
}

// profileFromCaller builds the exact tuple Core resolved for the registered
// caller. A caller without complete facts stays incomplete and can never bind.
func profileFromCaller(caller model.AppAccessCaller) model.SessionProfile {
	return model.NewSessionProfile(caller.OwnerID, caller.Harness, caller.Workspace)
}

func recordMatchesProfile(record inboxRecord, profile model.SessionProfile) bool {
	return profile.Complete() &&
		record.Inbox.OwnerID == profile.OwnerID &&
		record.Harness == profile.Harness &&
		record.Workspace == profile.Workspace
}

// profileMatchesCaller applies the tuple rule, with one deliberate exception:
// a registry never bound to Core (profileResolver nil) is a test/embedding
// wiring that has no Session facts, so it cannot compare a tuple. Production
// always binds Core at Activate.
func (r *Registry) profileMatchesCaller(record inboxRecord, caller model.AppAccessCaller) bool {
	if r.profileResolver == nil && !caller.Registered {
		return true
	}
	return recordMatchesProfile(record, profileFromCaller(caller))
}

// namedInboxTarget resolves the one named Inbox a subscription names, from its
// channel or its data.inbox_id filter. Default addresses are not Inbox targets.
func namedInboxTarget(req model.AppAccessRequest) (string, error) {
	if req.Channel != "" {
		if model.IsDefaultAddress(req.Channel) {
			return "", fmt.Errorf("default Inbox address %q was retired: %w", req.Channel, model.ErrForbidden)
		}
		if id, ok := strings.CutPrefix(req.Channel, InboxChannelPrefix); ok && id != "" {
			// keep going: the filter, when present, must agree
			for _, cond := range req.Filters {
				filterID, found, err := inboxIDConditionValue(cond)
				if err != nil {
					return "", err
				}
				if found && filterID != req.Channel && filterID != id {
					return "", fmt.Errorf("subscription channel %q does not match filter inbox_id %q: %w", req.Channel, filterID, model.ErrForbidden)
				}
			}
			return id, nil
		}
		return "", fmt.Errorf("channel %q is not a named Inbox address: %w", req.Channel, model.ErrForbidden)
	}
	for _, cond := range req.Filters {
		id, found, err := inboxIDConditionValue(cond)
		if err != nil {
			return "", err
		}
		if found {
			if model.IsDefaultAddress(id) {
				return "", fmt.Errorf("default Inbox address %q was retired: %w", id, model.ErrForbidden)
			}
			if strings.HasPrefix(id, InboxChannelPrefix) {
				id = strings.TrimPrefix(id, InboxChannelPrefix)
			}
			return id, nil
		}
	}
	return "", fmt.Errorf("an Inbox subscription requires a named inbox id or inbox.<id> channel: %w", model.ErrForbidden)
}

func namedInboxPublishTarget(r *Registry, req model.AppAccessRequest) (model.AppResource, bool) {
	if strings.HasPrefix(req.Channel, InboxChannelPrefix) {
		return r.inbox.ResourceByChannel(req.Channel)
	}
	for _, cond := range req.Filters {
		id, found, err := inboxIDConditionValue(cond)
		if err == nil && found {
			if strings.HasPrefix(id, InboxChannelPrefix) {
				id = strings.TrimPrefix(id, InboxChannelPrefix)
			}
			return r.inbox.ResourceByID(id)
		}
	}
	return model.AppResource{}, false
}

// ResolveEventAudience is the built-in Inbox binding: every named Inbox Event
// carries the bound profile audience, and a legacy_unbound Inbox refuses new
// publication. The tuple comes from private binding state, never from a sender.
func (r *Registry) ResolveEventAudience(ctx context.Context, appID, channel string) (model.EventAudience, bool, error) {
	if appID != InboxAppID || r.inbox == nil || !strings.HasPrefix(channel, InboxChannelPrefix) {
		return model.EventAudience{}, false, nil
	}
	inboxID := strings.TrimPrefix(channel, InboxChannelPrefix)
	record, ok := r.inbox.Binding(inboxID)
	if !ok {
		return model.EventAudience{}, false, fmt.Errorf("unknown inbox %q", inboxID)
	}
	if !record.Bound {
		return model.EventAudience{}, false, fmt.Errorf("inbox %q is legacy_unbound; publication is refused", inboxID)
	}
	profile := model.NewSessionProfile(record.Inbox.OwnerID, record.Harness, record.Workspace)
	return model.EventAudience{Mode: model.AudienceModeProfile, Key: profile.Key, InboxID: inboxID}, true, nil
}

// ResolveInboxBindings upgrades the Inbox file to version 2 and stamps retained
// Events. The host calls it after Core exists and before Core disables default
// routing.
func (r *Registry) ResolveInboxBindings(ctx context.Context) error {
	if r.inbox == nil {
		return nil
	}
	r.mu.RLock()
	resolver := r.profileResolver
	r.mu.RUnlock()
	var bind func(context.Context, string, model.SessionProfile) error
	if binder, ok := any(r.provider).(interface {
		BindInboxProfile(context.Context, string, model.SessionProfile) error
	}); ok {
		bind = binder.BindInboxProfile
	}
	if err := r.inbox.ResolveBindings(func(ctx context.Context, sessionID string) (model.SessionProfile, bool, error) {
		if resolver == nil {
			return model.SessionProfile{}, false, nil
		}
		return resolver.SessionProfile(ctx, sessionID)
	}, ctx, bind); err != nil {
		return err
	}
	// A file already at version 2 may still need the SQL audience stamp after a
	// crash between the rename and the Core transaction.
	for _, resource := range r.inbox.Resources() {
		record, ok := r.inbox.Binding(resource.ID)
		if !ok || !record.Bound || bind == nil {
			continue
		}
		profile := model.NewSessionProfile(record.Inbox.OwnerID, record.Harness, record.Workspace)
		if err := bind(ctx, resource.ID, profile); err != nil {
			return err
		}
	}
	return nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// AppTools returns discoverable tools provided by registered apps. Each definition
// names the App that owns it, so dispatch can check that a call was bound to the
// same App instead of trusting a tool argument.
func (r *Registry) AppTools() []model.AppToolDefinition {
	definitions := []model.AppToolDefinition{
		{
			Name:        "amg_inbox_create",
			Description: "Create a new named Inbox instance and receive its subscriber token directly.",
			App:         InboxAppID,
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{
						"type":        "string",
						"description": "Optional readable slug identifier (^[a-z0-9][a-z0-9_-]{0,63}$). Reserved prefixes (superseded:, session., agent., inbox., channel:) are rejected; omitted generates inb_<hex>.",
					},
					"name": map[string]any{
						"type":        "string",
						"description": "Display name of the new Inbox",
					},
				},
				"required": []string{"name"},
			},
		},
		{
			Name:        "amg_inbox_list",
			Description: "List named Inbox instances owned by the calling session or its stable owner (without exposing receiver tokens).",
			App:         InboxAppID,
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"status": map[string]any{
						"type":        "string",
						"enum":        []string{"active", "all"},
						"default":     "active",
						"description": "Filter Inboxes by status: active (default) or all (includes closed)",
					},
				},
				"additionalProperties": false,
			},
		},
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	ids := make([]string, 0, len(r.externalTools))
	for appID := range r.externalTools {
		if c, ok := r.compiled[appID]; ok && c.App.Enabled {
			ids = append(ids, appID)
		}
	}
	sort.Strings(ids)
	for _, appID := range ids {
		definitions = append(definitions, r.externalTools[appID]...)
	}
	definitions = append(definitions, timerapp.ToolDefinitions()...)
	return append(definitions, taskapp.ToolDefinitions()...)
}

// BackgroundApps returns the in-process Apps that own durable scheduled work. The
// host binds each one's long-lived scope and due handler at serve startup and
// never before: an occurrence that came due while nothing was running stays
// pending until its App is ready to act on it. A disabled App is left out, and
// its stored records stay inert instead of publishing into a closed App.
func (r *Registry) BackgroundApps() []model.BackgroundApp {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var apps []model.BackgroundApp
	if app, ok := r.compiled[timerapp.AppID]; ok && app.App.Enabled && r.timer != nil {
		apps = append(apps, r.timer)
	}
	if app, ok := r.compiled[taskapp.AppID]; ok && app.App.Enabled && r.tasks != nil {
		apps = append(apps, r.tasks)
	}
	return apps
}

// TaskApp exposes the Task App's domain to the host, which subscribes its
// lifecycle-fact channel and starts its reconciliation loop. It returns nil when
// the App is not compiled in, so a host never invents a Task backend.
func (r *Registry) TaskApp() *taskapp.App {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if app, ok := r.compiled[taskapp.AppID]; !ok || !app.App.Enabled {
		return nil
	}
	return r.tasks
}

// appToolOwner reports the App that owns one tool, and whether the tool exists.
func (r *Registry) appToolOwner(name string) (string, bool) {
	for _, definition := range r.AppTools() {
		if definition.Name == name {
			return definition.App, true
		}
	}
	return "", false
}

// CallAppTool executes an app tool for the scope Core bound to the call. The tool
// name and the App the catalog resolved as owner are the only authority this
// dispatch honors: a scope bound to another App is refused, and the tool arguments
// never name a caller.
func (r *Registry) CallAppTool(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	name := strings.TrimSpace(call.Name)
	owner, ok := r.appToolOwner(name)
	if !ok {
		return nil, fmt.Errorf("unknown app tool %q", name)
	}
	if call.Scope == nil || call.App != owner || call.Scope.AppID() != owner {
		return nil, fmt.Errorf("%w: app tool %q belongs to app %q", model.ErrForbidden, name, owner)
	}
	if authorizer, ok := r.provider.(interface {
		AcquireResourceTool(context.Context, string, string) (func(), error)
	}); ok {
		for _, definition := range r.AppTools() {
			if definition.Name == name && definition.ResourceID != "" {
				access := model.AccessContextFrom(ctx)
				access.SessionID = call.Scope.Caller().SessionID
				release, err := authorizer.AcquireResourceTool(model.WithAccessContext(ctx, access), owner, definition.ResourceID)
				if err != nil {
					return nil, err
				}
				defer release()
			}
		}
	}
	if owner == timerapp.AppID {
		if r.timer == nil {
			return nil, fmt.Errorf("timer app is unavailable")
		}
		return r.timer.Call(ctx, call, args)
	}
	if owner == taskapp.AppID {
		if r.tasks == nil {
			return nil, fmt.Errorf("task app is unavailable")
		}
		return r.tasks.Call(ctx, name, call.Scope, args)
	}
	switch name {
	case "amg_inbox_create":
		return r.callInboxCreate(ctx, call.Scope.Caller(), args)
	case "amg_inbox_list":
		return r.callInboxList(ctx, call.Scope.Caller(), args)
	default:
		return r.callExternalTool(ctx, call, args)
	}
}

func (r *Registry) callInboxCreate(ctx context.Context, caller model.CallerRef, args json.RawMessage) (any, error) {
	if r.inbox == nil {
		return nil, fmt.Errorf("inbox app is unavailable")
	}
	var input struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if len(args) > 0 {
		if err := json.Unmarshal(args, &input); err != nil {
			return nil, fmt.Errorf("invalid arguments: %w", err)
		}
	}
	if strings.TrimSpace(input.Name) == "" {
		return nil, fmt.Errorf("inbox name is required")
	}
	profile := model.SessionProfile{}
	if r.profileResolver != nil && caller.SessionID != "" {
		if resolved, ok, resolveErr := r.profileResolver.SessionProfile(ctx, caller.SessionID); resolveErr == nil && ok {
			profile = resolved
		}
	}
	inst, token, err := r.inbox.CreateInboxWithID(input.ID, input.Name, profile, caller.SessionID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"inbox":            inst,
		"token":            token,
		"credential_saved": false,
		"save": map[string]any{
			"inbox_id": inst.ID,
			"token":    token,
			"how":      "store the Inbox id and token in the repository's private configuration and hand the token to this process through AMG_TOKEN_FILE; AMG does not write native Harness configuration",
		},
	}, nil
}

func (r *Registry) callInboxList(ctx context.Context, caller model.CallerRef, args json.RawMessage) (any, error) {
	if r.inbox == nil {
		return nil, fmt.Errorf("inbox app is unavailable")
	}
	var input struct {
		Status string `json:"status"`
	}
	if len(bytes.TrimSpace(args)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(args))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&input); err != nil {
			return nil, fmt.Errorf("invalid arguments: %w", err)
		}
	}
	ownerID := strings.TrimSpace(caller.OwnerID)
	if ownerID == "" && r.profileResolver != nil && caller.SessionID != "" {
		if resolved, ok, resolveErr := r.profileResolver.SessionProfile(ctx, caller.SessionID); resolveErr == nil && ok {
			ownerID = resolved.OwnerID
		}
	}
	inboxes, err := r.inbox.ListOwned(caller.SessionID, ownerID, input.Status)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"inboxes": inboxes,
	}, nil
}

// ManageApp executes a trusted-network management action on an enabled App.
func (r *Registry) ManageApp(ctx context.Context, appID, action string, input json.RawMessage) (any, error) {
	access := model.AccessContextFrom(ctx)
	if !access.Management || access.SessionID != "" || access.Token != "" {
		return nil, model.ErrForbidden
	}
	r.mu.RLock()
	compiled, known := r.compiled[appID]
	var host *ExternalPluginHost
	if known {
		host = r.hosts[compiled.App.PluginID]
	}
	r.mu.RUnlock()
	if !known || host == nil || !host.isEnabled() {
		return nil, fmt.Errorf("%w: app %q has no enabled provider", model.ErrForbidden, appID)
	}
	return host.manageApp(ctx, appID, action, input)
}

// ManageResource executes management operations on app resources.
func (r *Registry) ManageResource(ctx context.Context, app, resourceID, action string) (any, error) {
	if action == "legacy-isolation" {
		access := model.AccessContextFrom(ctx)
		if !access.Management || access.SessionID != "" || access.Token != "" {
			return nil, model.ErrForbidden
		}
		r.mu.RLock()
		compiled, known := r.compiled[app]
		var host *ExternalPluginHost
		if known {
			host = r.hosts[compiled.App.PluginID]
		}
		r.mu.RUnlock()
		if !known || host == nil || !host.isEnabled() {
			return nil, model.ErrForbidden
		}
		var result model.LegacyThreadIsolation
		err := host.call(ctx, "resource.legacy-isolation", map[string]any{"app_id": app, "resource_id": resourceID}, &result)
		return result, err
	}
	if app != InboxAppID {
		return nil, fmt.Errorf("unknown app %q", app)
	}
	if r.inbox == nil {
		return nil, fmt.Errorf("inbox app is unavailable")
	}

	access := model.AccessContextFrom(ctx)
	if !access.Management {
		return nil, model.ErrForbidden
	}
	if _, ok := r.inbox.Binding(resourceID); !ok {
		return nil, fmt.Errorf("inbox %q not found", resourceID)
	}
	// Human/token management stays on the trusted-network management surface: it
	// carries no Agent Session or token header, and the user-approved contract
	// keeps credential reveal and close available there without a global key.
	// This authorization is management-only: it never grants an Agent read or
	// subscription, which still require the exact profile tuple plus token.
	switch action {
	case "credential":
		token, err := r.inbox.InboxCredential(resourceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"token": token,
		}, nil
	case "close":
		resource, err := r.inbox.CloseInbox(resourceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"resource": resource,
		}, nil
	default:
		return nil, fmt.Errorf("unknown action %q", action)
	}
}

// ResolveTarget resolves a target address to its destination App ID and
// concrete Resource ID (when the target names one). Only live addresses resolve:
// a named Inbox channel or resource id, or another App's declared resource. The
// retired default Inbox addresses (session.<id> / agent.<owner>), a bare session
// id and channel:<name> resolve to nothing.
func (r *Registry) ResolveTarget(target string) (string, string) {
	t := strings.TrimSpace(target)
	// Retired default addresses are not destinations: only a named Inbox instance
	// resolves to the Inbox App.
	if model.IsDefaultAddress(t) {
		return "", ""
	}
	if strings.HasPrefix(t, InboxChannelPrefix) {
		return InboxAppID, strings.TrimPrefix(t, InboxChannelPrefix)
	}
	if r.inbox != nil {
		if res, ok := r.inbox.ResourceByID(t); ok {
			return InboxAppID, res.ID
		}
		if res, ok := r.inbox.ResourceByChannel(t); ok {
			return InboxAppID, res.ID
		}
	}
	r.mu.RLock()
	for _, c := range r.compiled {
		for _, res := range c.App.Resources {
			if res.ID == t || res.Channel == t {
				appID, resID := c.App.ID, res.ID
				r.mu.RUnlock()
				return appID, resID
			}
		}
	}
	r.mu.RUnlock()
	return "", ""
}

// ResolveInbox resolves a named Inbox by exact id/inbox.<id> or unique name.
func (r *Registry) ResolveInbox(idOrName, sessionID, ownerID string) (model.AppResource, error) {
	if r.inbox == nil {
		return model.AppResource{}, fmt.Errorf("inbox app is unavailable")
	}
	return r.inbox.ResolveInbox(idOrName, sessionID, ownerID)
}

// ResolveTargetApp resolves a target address to its destination App.
func (r *Registry) ResolveTargetApp(target string) string {
	app, _ := r.ResolveTarget(target)
	return app
}

// SupportsOutboundSend reports whether app implements direct outbound delivery
// via OnSend rather than internal Inbox event composition.
func (r *Registry) SupportsOutboundSend(app string) bool {
	r.mu.RLock()
	c, ok := r.compiled[app]
	r.mu.RUnlock()
	return ok && c.App.MessageSender
}

// SendAppMessage delivers an amg_send request through the target App's live
// external plugin process using the Core-bound ToolCallScope.
func (r *Registry) SendAppMessage(ctx context.Context, scope model.ToolCallScope, req model.AppSendRequest) (any, error) {
	if scope == nil || scope.AppID() != req.AppID {
		return nil, fmt.Errorf("%w: outbound send scope does not match target app %q", model.ErrForbidden, req.AppID)
	}
	r.mu.RLock()
	c, ok := r.compiled[req.AppID]
	var host *ExternalPluginHost
	if ok {
		host = r.hosts[c.App.PluginID]
	}
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown app: %q", req.AppID)
	}
	if !c.App.Enabled || host == nil || !host.isEnabled() {
		return nil, fmt.Errorf("%w: app %q is disabled", model.ErrForbidden, req.AppID)
	}
	if !c.App.MessageSender {
		return nil, fmt.Errorf("app %q does not support outbound send", req.AppID)
	}
	return host.sendAppMessage(ctx, scope, req)
}

// ComposeMessage constructs an Event for an app target from a SendRequest. An
// empty or unresolved app is refused: nothing may reinterpret a target the
// catalog does not own.
func (r *Registry) ComposeMessage(ctx context.Context, app, sender string, req model.SendRequest) (model.Event, error) {
	if app == "" {
		app = r.ResolveTargetApp(req.Target)
	}
	switch app {
	case InboxAppID:
		if r.inbox == nil {
			return model.Event{}, fmt.Errorf("inbox app is unavailable")
		}
		return ComposeInboxMessage(r.inbox, sender, req)
	case "":
		return model.Event{}, fmt.Errorf("target %q does not resolve to an app: use a named inbox.<id> or a registered app resource", strings.TrimSpace(req.Target))
	default:
		return model.Event{}, fmt.Errorf("app %q does not support message composition", app)
	}
}

// Normalize processes event summaries, dedup keys, and merge keys for enabled apps only.
func (r *Registry) Normalize(appID string, event model.Event) (model.Event, error) {
	r.mu.RLock()
	c, ok := r.compiled[appID]
	var host *ExternalPluginHost
	if ok {
		host = r.hosts[c.App.PluginID]
	}
	r.mu.RUnlock()

	if !ok {
		return event, fmt.Errorf("unknown app: %q", appID)
	}
	if !c.App.Enabled {
		return event, fmt.Errorf("app %q is disabled", appID)
	}

	switch appID {
	case UnrecognizedAppID:
		return NormalizeUnrecognizedEvent(event)
	case "github":
		return NormalizeGitHub(event)
	case "linear":
		return NormalizeLinear(event)
	case InboxAppID:
		return NormalizeInboxEvent(r.inbox, event)
	case timerapp.AppID:
		return NormalizeTimerEvent(event)
	}

	if host != nil && host.isEnabled() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		normalized, err := host.Normalize(ctx, appID, event)
		if err != nil {
			return event, err
		}
		// Whether a source is verified is the gateway's fact, not a plugin's: a
		// normalizer shapes payload, type and summary, and whatever it wrote into
		// the source descriptor's trust field is discarded in favour of the value
		// the admitting entry point decided.
		normalized.Source.Verified = event.Source.Verified
		return normalized, nil
	}

	event.AppID = appID
	title, body := event.Summary.Title, event.Summary.Body
	if title == "" {
		title = c.App.Name
	}
	if body == "" {
		body = string(event.Data)
	}
	wasTruncated := event.Summary.Truncated
	event.Summary = LimitSummary(title, body)
	event.Summary.Truncated = event.Summary.Truncated || wasTruncated
	return event, nil
}

// RecognizeInbound probes the plugin catalog with one raw inbound request. A
// plugin that claims the payload returns its not-yet-normalized event; when
// nothing claims it, the failure the Unrecognized App stages is returned. A
// plugin that recognizes a payload but cannot parse it yields a schema_invalid
// staging failure carrying its error, so a malformed claim is still stored for
// debugging instead of vanishing into an HTTP error. No fallback App exists:
// POST /webhook is a server-owned endpoint and an unclaimed request is staged,
// never delivered.
func (r *Registry) RecognizeInbound(ctx context.Context, headers map[string]string, body []byte) (*model.Event, UnrecognizedFailure) {
	r.mu.RLock()
	ghEnabled := r.compiled["github"] != nil && r.compiled["github"].App.Enabled
	lnEnabled := r.compiled["linear"] != nil && r.compiled["linear"].App.Enabled
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.isEnabled() {
			hosts = append(hosts, h)
		}
	}
	r.mu.RUnlock()

	if ghEnabled {
		if ev, recognized := RecognizeGitHub(headers, json.RawMessage(body)); recognized {
			return ev, UnrecognizedFailure{}
		}
	}
	if lnEnabled {
		if ev, recognized := RecognizeLinear(headers, json.RawMessage(body)); recognized {
			return ev, UnrecognizedFailure{}
		}
	}
	for _, h := range hosts {
		ev, recognized, err := h.Recognize(ctx, headers, json.RawMessage(body))
		if recognized {
			if err != nil {
				return nil, UnrecognizedFailure{Reason: UnrecognizedReasonSchemaInvalid, Detail: err.Error()}
			}
			if ev != nil {
				return ev, UnrecognizedFailure{}
			}
		}
	}
	return nil, UnrecognizedFailure{Reason: UnrecognizedReasonNoPluginClaimed, Detail: "no installed plugin recognized the request"}
}

// Dispatch invokes downstream behaviors. Trigger points are "subscription_match" or
// "notification"; silent (subscription_match) events dispatch without notifications.
// A failing behavior is isolated: it never blocks other behaviors.
func (r *Registry) Dispatch(ctx context.Context, event model.BehaviorEvent) error {
	r.mu.RLock()
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.isEnabled() {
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
// Validation and compilation happen under the catalog lock (in-memory only); the
// child process is started outside it so a slow plugin cannot stall catalog readers.
func (r *Registry) Install(ctx context.Context, path string) error {
	host, err := NewExternalPluginHost(path)
	if err != nil {
		return fmt.Errorf("load plugin from %s: %w", path, err)
	}
	return r.installHost(ctx, host, path)
}

// installHost publishes one loaded host through the shared install lifecycle.
func (r *Registry) installHost(ctx context.Context, host *ExternalPluginHost, path string) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return fmt.Errorf("registry is closed")
	}
	if _, exists := r.hosts[host.manifest.ID]; exists {
		r.mu.Unlock()
		return fmt.Errorf("plugin %q is already installed", host.manifest.ID)
	}
	pending, err := r.prepareAppsLocked(host)
	r.mu.Unlock()
	if err != nil {
		return err
	}

	startErr := host.Start(ctx)
	if startErr != nil && !isVaultEnvError(startErr) {
		return fmt.Errorf("start plugin %s: %w", host.manifest.ID, startErr)
	}

	if err := r.commitInstallLocked(host, pending, path); err != nil {
		_ = host.Stop()
		return err
	}
	if startErr == nil {
		r.activateHost(host)
	} else {
		// The plugin is installed and its declarations are published, which is what lets
		// an operator store the missing value; the process is not running and the reason
		// stays on the plugin record. The install still reports the failure, because
		// "installed but unable to start" must never read as success.
		return fmt.Errorf("plugin %s installed, but its process did not start: %w", host.manifest.ID, startErr)
	}
	return nil
}

// ApplyConfigured applies one declaratively configured plugin entry so repeated
// `serve --config` on a data dir that already has the plugin installed converges
// instead of failing. The explicit duplicate rejection of `plugin install`
// (Install) is untouched: only configuration application is idempotent.
//
// The same plugin id loaded from the same manifest file keeps its identity and
// installed state and no child is spawned twice: registry restoration and this
// call both read the current manifest file, so a changed env or manifest is
// picked up by the restored host without leaving a stale child behind. A
// different manifest file claiming the same plugin id is an incompatible
// collision and fails clearly instead of being silently ignored.
func (r *Registry) ApplyConfigured(ctx context.Context, path string, enabled *bool) error {
	fresh, err := NewExternalPluginHost(path)
	if err != nil {
		return fmt.Errorf("load plugin from %s: %w", path, err)
	}

	r.mu.RLock()
	installed, installedPath := r.hosts[fresh.manifest.ID], ""
	if installed != nil {
		installedPath = installed.manifestPath
	}
	r.mu.RUnlock()

	manifestFile := path
	if info, statErr := os.Stat(path); statErr == nil && info.IsDir() {
		manifestFile = filepath.Join(path, "plugin.json")
	}
	if installed != nil && !samePluginSource(manifestFile, installedPath) {
		return fmt.Errorf("plugin %q is already installed from %s; configured path %s claims the same id from a different manifest", fresh.manifest.ID, installedPath, path)
	}
	if installed == nil {
		// A plugin that only lacks a stored value is installed with its error recorded.
		// Declarative startup must still come up, because the gateway is where the value
		// gets stored; anything else is a real configuration failure.
		if err := r.installHost(ctx, fresh, path); err != nil && !isVaultEnvError(err) {
			return err
		}
	}

	if enabled == nil {
		return nil
	}
	// Only a real state change toggles the child: an already-running child is
	// never restarted and an already-stopped one never churns.
	r.mu.RLock()
	host := r.hosts[fresh.manifest.ID]
	if host == nil {
		// Uninstalled concurrently: treat the configured entry as an install.
		r.mu.RUnlock()
		return r.installHost(ctx, fresh, path)
	}
	current := host.isEnabled()
	r.mu.RUnlock()
	if current != *enabled {
		return r.SetEnabled(ctx, fresh.manifest.ID, *enabled)
	}
	return nil
}

// samePluginSource reports whether a configured plugin path and the path an
// installed host was loaded from resolve to the same manifest file, so a reapply
// of the same plugin is never mistaken for an id collision over path spelling.
func samePluginSource(configuredPath, installedPath string) bool {
	if configuredPath == installedPath {
		return true
	}
	a, errA := filepath.EvalSymlinks(configuredPath)
	b, errB := filepath.EvalSymlinks(installedPath)
	if errA == nil && errB == nil {
		return a == b
	}
	return filepath.Clean(configuredPath) == filepath.Clean(installedPath)
}

// prepareAppsLocked validates ids and compiles schemas without touching children.
func (r *Registry) prepareAppsLocked(host *ExternalPluginHost) (map[string]*CompiledApp, error) {
	return r.prepareAppsLockedWith(host, false)
}

// prepareAppsLockedWith compiles one host's Apps. A host whose runtime claim
// was already refused still publishes its App directory (allowRuntimeConflict),
// so its history stays readable even though the runtime id stays unroutable.
func (r *Registry) prepareAppsLockedWith(host *ExternalPluginHost, allowRuntimeConflict bool) (map[string]*CompiledApp, error) {
	pending := make(map[string]*CompiledApp)
	// Every host gets the vault before it can start, whichever path created it
	// (install, configured apply or restore), so a child environment is always
	// resolved from the same store.
	host.setVault(r.vault)
	for _, app := range host.CachedApps() {
		if _, exists := pending[app.ID]; exists {
			return nil, fmt.Errorf("plugin %q declares app %q twice", host.manifest.ID, app.ID)
		}
		if err := r.appIDConflictLocked(host.manifest.ID, app.ID); err != nil {
			return nil, err
		}
		compiled, err := CompileApp(app)
		if err != nil {
			return nil, fmt.Errorf("plugin %q app %q: %w", host.manifest.ID, app.ID, err)
		}
		pending[app.ID] = compiled
	}
	if !allowRuntimeConflict {
		if err := r.runtimeConflictLocked(host); err != nil {
			return nil, err
		}
	}
	return pending, nil
}

// appIDConflictLocked reports whether one app declaration may be published. A live
// owner always blocks the id; a retired directory may only be reclaimed by its own
// plugin id, which is the re-install / upgrade path.
func (r *Registry) appIDConflictLocked(pluginID, appID string) error {
	existing, ok := r.compiled[appID]
	if !ok {
		return nil
	}
	owner := existing.App.PluginID
	if r.ownerActiveLocked(owner) {
		return fmt.Errorf("app id collision: %q is already registered by active plugin %q", appID, owner)
	}
	if owner != pluginID {
		return fmt.Errorf("app id collision: %q is owned by uninstalled plugin %q; uninstall cannot be bypassed from plugin %q", appID, owner, pluginID)
	}
	return nil
}

// runtimeConflictLocked rejects a host that declares an execution target another
// installed plugin owns. A runtime id is a durable name a frozen snapshot stores,
// and disabling the current owner does not release that identity: the reservation
// is taken across every installed host, enabled or not.
func (r *Registry) runtimeConflictLocked(host *ExternalPluginHost) error {
	for _, spec := range host.DeclaredRuntimes() {
		if spec.ID == "" {
			return fmt.Errorf("plugin %q declares a runtime without an id", host.manifest.ID)
		}
		if ownerID, found := r.runtimeOwnerConflictLocked(host.manifest.ID, spec.ID); found {
			return fmt.Errorf("runtime id collision: %q is already declared by installed plugin %q", spec.ID, ownerID)
		}
	}
	return nil
}

// runtimeOwnerConflictLocked resolves the installed plugin already declaring
// runtimeID, ignoring the given plugin id, which keeps its own claim on re-install.
func (r *Registry) runtimeOwnerConflictLocked(pluginID, runtimeID string) (string, bool) {
	ids := make([]string, 0, len(r.hosts))
	for id := range r.hosts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if id == pluginID {
			continue
		}
		if r.unavailable[id] {
			// A host whose declarations were rejected never owns what it declared:
			// its refused claim must not reserve the id against the plugin that
			// legitimately holds it.
			continue
		}
		for _, declared := range r.hosts[id].DeclaredRuntimes() {
			if declared.ID == runtimeID {
				return id, true
			}
		}
	}
	return "", false
}

// commitInstallLocked publishes a started host, re-checking ids claimed meanwhile.
func (r *Registry) commitInstallLocked(host *ExternalPluginHost, pending map[string]*CompiledApp, path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.commitHostLocked(host, pending, path)
}

// commitHostLocked publishes a validated host and persists the state. The caller
// holds r.mu. Both installation and restoration publish through this path, so a
// restart can never bypass the ownership checks an install performs.
func (r *Registry) commitHostLocked(host *ExternalPluginHost, pending map[string]*CompiledApp, path string) error {
	return r.commitHostLockedWith(host, pending, path, false)
}

// commitHostLockedWith publishes one host. allowRuntimeConflict publishes the
// App directory of a host whose runtime claim was already refused, so its
// historical Apps stay readable while the host itself is demoted: the runtime
// id must never become routable, but losing the history would be a different,
// destructive outcome.
func (r *Registry) commitHostLockedWith(host *ExternalPluginHost, pending map[string]*CompiledApp, path string, allowRuntimeConflict bool) error {
	// A plugin with a process may have replaced its manifest declarations at
	// initialize (schema, delivery, ask, resources), so the published catalog is
	// rebuilt from what the process actually declared. A declaration-only
	// plugin has no handshake: its manifest is the declaration.
	if host.manifest.Command != "" {
		refreshed, err := r.prepareAppsLockedWith(host, allowRuntimeConflict)
		if err != nil {
			return err
		}
		pending = refreshed
	}
	// Close may have run while the child was starting: the registry never publishes
	// into a shutdown, so the install that started the child stops it instead of
	// leaving a live process behind a closed registry.
	if r.closed {
		return fmt.Errorf("registry is closed")
	}
	if _, exists := r.hosts[host.manifest.ID]; exists {
		return fmt.Errorf("plugin %q was installed concurrently", host.manifest.ID)
	}
	for id := range pending {
		if existing, ok := r.compiled[id]; ok && r.ownerActiveLocked(existing.App.PluginID) {
			return fmt.Errorf("app id collision: %q was claimed by active plugin %q while starting", id, existing.App.PluginID)
		}
	}
	if !allowRuntimeConflict {
		if err := r.claimRuntimeOwnershipLocked(host); err != nil {
			return err
		}
	}

	// A published host owns its declarations again, so an earlier rejection of this
	// plugin id is spent: its execution targets reserve from here on.
	delete(r.unavailable, host.manifest.ID)

	for id, compiled := range pending {
		compiled.App.Enabled = host.isEnabled()
		r.compiled[id] = compiled
	}
	r.hosts[host.manifest.ID] = host
	r.installedPaths = append(r.installedPaths, path)

	if err := r.saveStateLocked(); err != nil {
		return fmt.Errorf("save state after install: %w", err)
	}
	return nil
}

// builtinProviderIDs are the always-present in-process app providers.
var builtinProviderIDs = map[string]bool{"builtin": true, "github": true, "linear": true}

// ownerActiveLocked reports whether a plugin id currently owns live registrations.
// Retired (uninstalled) owners keep only historical catalog entries.
func (r *Registry) ownerActiveLocked(pluginID string) bool {
	if builtinProviderIDs[pluginID] {
		return true
	}
	_, installed := r.hosts[pluginID]
	return installed
}

// SetEnabled toggles a plugin or a builtin app. Disabling stops future dispatch
// while historical schemas remain cached for read-only Pad queries.
func (r *Registry) SetEnabled(ctx context.Context, id string, enabled bool) error {
	r.mu.Lock()

	// Builtin or already-cached app id (no host).
	if c, ok := r.compiled[id]; ok {
		if _, isHost := r.hosts[id]; !isHost {
			c.App.Enabled = enabled
			err := r.saveStateLocked()
			r.mu.Unlock()
			return err
		}
	}

	host, ok := r.hosts[id]
	if !ok {
		r.mu.Unlock()
		return fmt.Errorf("plugin %q not found", id)
	}

	// Enabling publishes the host's execution targets, so the ownership check is
	// repeated here: a declaration that was rejected at install time must never
	// become live merely because this host was toggled.
	if enabled {
		if r.closed {
			r.mu.Unlock()
			return fmt.Errorf("registry is closed")
		}
		if r.unavailable[id] {
			// A host whose declarations were rejected was never published: enabling
			// it would make claims the gateway already refused become routable.
			cause := strings.TrimSpace(host.Info().Error)
			r.mu.Unlock()
			if cause == "" {
				cause = "its declarations were rejected"
			}
			return fmt.Errorf("plugin %q cannot be enabled: %s", id, cause)
		}
		if err := r.claimRuntimeOwnershipLocked(host); err != nil {
			r.mu.Unlock()
			return err
		}
	}

	host.setEnabled(enabled)
	r.mu.Unlock()

	// Child lifecycle runs outside the catalog lock.
	if enabled {
		if err := host.Start(ctx); err != nil {
			return fmt.Errorf("enable plugin %s: %w", id, err)
		}
		// The handshake may have replaced the manifest's execution targets, and a
		// claim that conflicts with a live owner must never become routable.
		if err := r.revalidateRuntimeOwnership(host); err != nil {
			_ = host.Stop()
			r.demoteUnavailable(host, err)
			return err
		}
		r.mu.Lock()
		for _, app := range host.CachedApps() {
			if c, ok := r.compiled[app.ID]; ok {
				c.App.Enabled = true
				c.App.Resources = append([]model.AppResource(nil), app.Resources...)
				c.App.ScheduleHandler = app.ScheduleHandler
				c.App.ReadReceipts = app.ReadReceipts
				c.App.MessageSender = app.MessageSender
			}
		}
		r.mu.Unlock()
		r.activateHost(host)
	} else {
		host.deactivateApps()
		_ = host.Stop()
	}

	r.mu.Lock()
	// An Uninstall or Close that ran while the child was starting or stopping is
	// authoritative: the registry no longer holds this host, so its enabled state
	// must not be written back. An enable would otherwise re-enable the App entries
	// of a plugin that is no longer installed.
	if enabled && (r.closed || r.hosts[id] != host) {
		r.mu.Unlock()
		_ = host.Stop()
		return fmt.Errorf("plugin %q is no longer installed", id)
	}
	if !enabled {
		// A disabled plugin keeps its ids but publishes them as disabled: the
		// claim is refreshed, never released.
		if claimErr := r.claimRuntimeOwnershipLocked(host); claimErr != nil {
			host.recordErr(claimErr)
		}
	}
	for _, app := range host.CachedApps() {
		if c, ok := r.compiled[app.ID]; ok {
			c.App.Enabled = enabled
		}
	}
	err := r.saveStateLocked()
	r.mu.Unlock()
	return err
}

// Uninstall terminates a plugin while retaining its app schemas as disabled
// so historical events stay readable in the Pad.
func (r *Registry) Uninstall(ctx context.Context, id string) error {
	r.mu.Lock()
	host, ok := r.hosts[id]
	if !ok {
		r.mu.Unlock()
		return fmt.Errorf("plugin %q not found", id)
	}
	delete(r.hosts, id)
	delete(r.unavailable, id)
	r.releaseRuntimeOwnershipLocked(id)

	for _, app := range host.CachedApps() {
		if c, ok := r.compiled[app.ID]; ok {
			c.App.Enabled = false
		}
		delete(r.externalTools, app.ID)
	}

	kept := r.installedPaths[:0]
	for _, p := range r.installedPaths {
		if !containsPluginID(p, id) {
			kept = append(kept, p)
		}
	}
	r.installedPaths = kept

	err := r.saveStateLocked()
	r.mu.Unlock()

	// Terminating the child runs outside the catalog lock.
	_ = host.Stop()
	return err
}

// Plugins returns snapshot info of all plugins.
func (r *Registry) Plugins() []model.PluginInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var builtinApps []model.App
	for _, c := range r.compiled {
		if c.App.PluginID == "builtin" || c.App.PluginID == "github" || c.App.PluginID == "linear" {
			builtinApps = append(builtinApps, r.appWithResources(c.App))
		}
	}
	sort.Slice(builtinApps, func(i, j int) bool { return builtinApps[i].ID < builtinApps[j].ID })

	list := []model.PluginInfo{{
		ID:              "builtin",
		Name:            "Built-in Apps",
		Version:         "1.0.0",
		ProtocolVersion: SupportedProtocolVersion,
		Enabled:         true,
		Apps:            builtinApps,
	}}

	for _, h := range r.hosts {
		info := h.Info()
		sort.Slice(info.Apps, func(i, j int) bool { return info.Apps[i].ID < info.Apps[j].ID })
		sort.Strings(info.Behaviors)
		list = append(list, info)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

func (r *Registry) saveStateLocked() error {
	if r.dataDir == "" {
		return nil
	}
	state := StateFile{
		InstalledPaths:      r.installedPaths,
		EnabledStates:       make(map[string]bool),
		PluginEnabledStates: make(map[string]bool),
	}
	for id, app := range r.compiled {
		state.EnabledStates[id] = app.App.Enabled
	}
	// The plugin's own bit is read under h.mu, never derived from its app
	// entries: a plugin with no apps must still persist its enabled state.
	for id, host := range r.hosts {
		state.PluginEnabledStates[id] = host.isEnabled()
	}
	// A path whose manifest could not be read keeps the enabled bits it was last
	// stored with: the live catalog cannot reattribute them without the manifest, and
	// dropping them would silently re-enable a plugin the user had disabled. A live
	// entry always wins, so nothing this registry knows is overwritten.
	if r.unrestored != nil {
		for id, en := range r.unrestored.EnabledStates {
			if _, live := state.EnabledStates[id]; !live {
				state.EnabledStates[id] = en
			}
		}
		for id, en := range r.unrestored.PluginEnabledStates {
			if _, live := state.PluginEnabledStates[id]; !live {
				state.PluginEnabledStates[id] = en
			}
		}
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

// Activate binds the authoritative App scope provider and activates every
// running external host: tool discovery plus one background App scope per
// declared App. It runs once Core exists; before that, a metadata handshake
// alone never grants business write authority.
func (r *Registry) Activate(provider model.AppScopeProvider) {
	r.mu.Lock()
	r.provider = provider
	if resolver, ok := provider.(sessionProfileResolver); ok {
		r.profileResolver = resolver
	}
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		if h.isEnabled() && !r.unavailable[h.manifest.ID] {
			hosts = append(hosts, h)
		}
	}
	r.mu.Unlock()
	for _, h := range hosts {
		r.activateHost(h)
	}
}

// activateHost discovers a running host's tools and activates its background
// App scopes. A tool name has exactly one owner: a colliding declaration is
// refused instead of overriding the registered one.
func (r *Registry) activateHost(host *ExternalPluginHost) {
	r.mu.RLock()
	provider := r.provider
	r.mu.RUnlock()
	if provider == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), handshakeTimeout)
	defer cancel()
	tools, err := host.activateApps(ctx, provider)
	if err != nil {
		host.recordErr(fmt.Errorf("discover app tools: %w", err))
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	// Replace this plugin's previous definitions so re-activation never serves
	// a stale tool.
	for appID := range r.externalTools {
		if c, ok := r.compiled[appID]; ok && c.App.PluginID == host.manifest.ID {
			delete(r.externalTools, appID)
		}
	}
	claimed := make(map[string]string)
	for appID, defs := range r.externalTools {
		for _, def := range defs {
			claimed[def.Name] = appID
		}
	}
	for name := range r.reservedTools {
		claimed[name] = ""
	}
	claimed["amg_inbox_create"] = InboxAppID
	claimed["amg_inbox_list"] = InboxAppID
	for appID, defs := range tools {
		if c, ok := r.compiled[appID]; !ok || c.App.PluginID != host.manifest.ID {
			host.recordErr(fmt.Errorf("plugin %q declared a tool for unregistered app %q", host.manifest.ID, appID))
			continue
		}
		kept := make([]model.AppToolDefinition, 0, len(defs))
		for _, def := range defs {
			if owner, exists := claimed[def.Name]; exists && owner != appID {
				where := "a built-in tool"
				if owner != "" {
					where = fmt.Sprintf("the tool owned by app %q", owner)
				}
				host.recordErr(fmt.Errorf("tool %q of app %q collides with %s and was refused", def.Name, appID, where))
				continue
			}
			claimed[def.Name] = appID
			kept = append(kept, def)
		}
		if len(kept) > 0 {
			r.externalTools[appID] = kept
		}
	}
}

// reservedToolSet indexes the built-in tool names one Registry must protect.
func reservedToolSet(names []string) map[string]bool {
	set := make(map[string]bool, len(names))
	for _, name := range names {
		if name = strings.TrimSpace(name); name != "" {
			set[name] = true
		}
	}
	return set
}

// callExternalTool routes one App tool call to the plugin process that owns
// the App. Ownership comes from the registered catalog, never from a tool
// argument, a tool name pattern or a plugin id supplied by the caller.
func (r *Registry) callExternalTool(ctx context.Context, call model.AppToolCall, args json.RawMessage) (any, error) {
	r.mu.RLock()
	c, known := r.compiled[call.App]
	var host *ExternalPluginHost
	if known {
		host = r.hosts[c.App.PluginID]
	}
	r.mu.RUnlock()
	if !known || host == nil {
		return nil, fmt.Errorf("%w: app tool %q has no provider", model.ErrForbidden, call.Name)
	}
	if !host.isEnabled() {
		return nil, fmt.Errorf("%w: app %q is disabled", model.ErrForbidden, call.App)
	}
	return host.callAppTool(ctx, call, args)
}

func (r *Registry) ValidateResourceBinding(ctx context.Context, appID, resourceID string) error {
	r.mu.RLock()
	compiled, known := r.compiled[appID]
	var host *ExternalPluginHost
	if known {
		host = r.hosts[compiled.App.PluginID]
	}
	r.mu.RUnlock()
	if !known || host == nil || !host.isEnabled() {
		return fmt.Errorf("%w: resource binding has no enabled App provider", model.ErrForbidden)
	}
	var result map[string]any
	return host.call(ctx, "resource.binding.validate", map[string]any{"app_id": appID, "resource_id": resourceID}, &result)
}
