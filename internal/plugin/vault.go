package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// Vault wiring on the plugin side. The vault itself belongs to Core; the registry only
// knows what a manifest declares, so it validates the declarations, resolves exactly
// the declared names for one plugin process, and stops a process whose values changed.
// No secret ever crosses this file: values exist only inside the child's environment
// block built at spawn time.

// vaultEnvError reports a process that cannot start because the values its manifest
// declares are not available. It is distinct from every other start failure on purpose:
// the declarations themselves are valid, so the plugin stays installed (its catalog entry
// is what lets an operator store the missing value) and the next call retries the spawn.
type vaultEnvError struct {
	pluginID string
	err      error
}

func (e *vaultEnvError) Error() string { return e.err.Error() }

func (e *vaultEnvError) Unwrap() error { return e.err }

func isVaultEnvError(err error) bool {
	var target *vaultEnvError
	return errors.As(err, &target)
}

// envNamePattern is the shape a manifest may name for an injected variable. It is the
// portable subset every platform accepts, so a plugin that starts on macOS starts on
// Linux too.
var envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// vaultNamePattern is the shape of a declared credential or setting name. It is used
// in management URLs, so it is deliberately narrow.
var vaultNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

// vaultReservedEnvPrefix is the master-key namespace. No declaration may use it and no
// inherited parent variable with that prefix ever reaches a plugin child.
const vaultReservedEnvPrefix = "AMG_VAULT_"

// gatewayReservedEnvPrefix is AMG's own variable namespace. A newly declared credential or
// setting may not inject into it, because that would shadow a gateway value the plugin was
// given. Existing manifest env entries may keep using it: that is the plaintext
// configuration path this repository already ships plugins with.
const gatewayReservedEnvPrefix = "AMG_"

// validateVaultDeclarations checks the credential and setting declarations of one
// manifest. Everything here is an install-time refusal: an environment name that
// shadows the parent, a duplicate name, or a plaintext copy of a credential would
// otherwise surface as a mysterious runtime failure.
func validateVaultDeclarations(m *Manifest) error {
	envs := make(map[string]string, len(m.Env))
	for k := range m.Env {
		if !envNamePattern.MatchString(k) {
			return fmt.Errorf("plugin %q declares env %q, which is not a valid environment variable name", m.ID, k)
		}
		if strings.HasPrefix(k, vaultReservedEnvPrefix) {
			return fmt.Errorf("plugin %q declares env %q: the %s prefix belongs to the vault", m.ID, k, vaultReservedEnvPrefix)
		}
		envs[k] = "manifest env"
	}

	for _, app := range m.Apps {
		names := make(map[string]bool)
		for _, c := range app.Credentials {
			if err := validateVaultName(m.ID, app.ID, c.Name, "credential"); err != nil {
				return err
			}
			if names[c.Name] {
				return fmt.Errorf("plugin %q app %q declares %q more than once", m.ID, app.ID, c.Name)
			}
			names[c.Name] = true
			if err := claimVaultEnv(envs, m.ID, app.ID, "credential", c.Name, c.Env); err != nil {
				return err
			}
		}
		for _, s := range app.Settings {
			if err := validateVaultName(m.ID, app.ID, s.Name, "setting"); err != nil {
				return err
			}
			if names[s.Name] {
				return fmt.Errorf("plugin %q app %q declares %q more than once", m.ID, app.ID, s.Name)
			}
			names[s.Name] = true
			if err := claimVaultEnv(envs, m.ID, app.ID, "setting", s.Name, s.Env); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateVaultName(pluginID, appID, name, kind string) error {
	if !vaultNamePattern.MatchString(name) {
		return fmt.Errorf("plugin %q app %q declares %s name %q: names must match %s", pluginID, appID, kind, name, vaultNamePattern)
	}
	return nil
}

// claimVaultEnv reserves one environment name for a declaration. A name may only be
// injected by one declaration of one plugin: the child environment is flat, so a
// second claim would silently decide which value wins.
func claimVaultEnv(envs map[string]string, pluginID, appID, kind, name, env string) error {
	if !envNamePattern.MatchString(env) {
		return fmt.Errorf("plugin %q app %q declares %s %q with env %q, which is not a valid environment variable name", pluginID, appID, kind, name, env)
	}
	if strings.HasPrefix(env, vaultReservedEnvPrefix) {
		return fmt.Errorf("plugin %q app %q declares %s %q with env %q: the %s prefix belongs to the vault", pluginID, appID, kind, name, env, vaultReservedEnvPrefix)
	}
	if strings.HasPrefix(env, gatewayReservedEnvPrefix) {
		return fmt.Errorf("plugin %q app %q declares %s %q with env %q: the %s prefix is reserved by AMG", pluginID, appID, kind, name, env, gatewayReservedEnvPrefix)
	}
	if owner, taken := envs[env]; taken {
		return fmt.Errorf("plugin %q app %q declares %s %q with env %q, already used by %s", pluginID, appID, kind, name, env, owner)
	}
	envs[env] = fmt.Sprintf("app %q %s %q", appID, kind, name)
	return nil
}

// vaultRefs lists every name this manifest declares, in manifest order. The refs are
// built from this manifest only, so a plugin process can never ask for a name that
// belongs to an App another plugin declares.
func (m Manifest) vaultRefs() []model.VaultRef {
	var refs []model.VaultRef
	for _, app := range m.Apps {
		for _, c := range app.Credentials {
			refs = append(refs, model.VaultRef{App: app.ID, Name: c.Name, Env: c.Env})
		}
		for _, s := range app.Settings {
			refs = append(refs, model.VaultRef{App: app.ID, Name: s.Name, Env: s.Env})
		}
	}
	return refs
}

// declaredEnvNames is the set of variables this manifest owns. A parent process
// variable with one of these names is dropped before the declared value is applied, so
// an inherited environment can never shadow a credential.
func (m Manifest) declaredEnvNames() map[string]bool {
	out := make(map[string]bool, len(m.Env))
	for k := range m.Env {
		out[k] = true
	}
	for _, ref := range m.vaultRefs() {
		out[ref.Env] = true
	}
	return out
}

// declarationFor resolves the metadata a ref was built from.
func (m Manifest) declarationFor(ref model.VaultRef) (model.VaultDeclaration, bool) {
	for _, app := range m.Apps {
		if app.ID != ref.App {
			continue
		}
		if d, ok := app.VaultDeclaration(ref.Name); ok {
			return d, true
		}
	}
	return model.VaultDeclaration{}, false
}

// spawnEnv builds the complete environment of one plugin child: the inherited
// environment minus AMG's own namespace and minus every name this manifest declares,
// then the manifest's plaintext env, then the resolved values. The master key is never
// part of this list, and a missing required credential fails the spawn with the reason
// instead of starting a plugin that will fail later for no visible cause.
func (h *ExternalPluginHost) spawnEnv(ctx context.Context) ([]string, error) {
	reserved := h.manifest.declaredEnvNames()
	env := make([]string, 0, len(os.Environ())+len(h.manifest.Env))
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, vaultReservedEnvPrefix) || reserved[name] {
			continue
		}
		env = append(env, kv)
	}

	manifestKeys := make([]string, 0, len(h.manifest.Env))
	for k := range h.manifest.Env {
		manifestKeys = append(manifestKeys, k)
	}
	sort.Strings(manifestKeys)
	for _, k := range manifestKeys {
		env = append(env, k+"="+h.manifest.Env[k])
	}

	// A process generation about to be built has not resolved anything yet.
	h.injectedRefs = nil
	refs := h.manifest.vaultRefs()
	if len(refs) == 0 {
		return env, nil
	}
	if h.vault == nil {
		return nil, &vaultEnvError{pluginID: h.manifest.ID, err: fmt.Errorf("plugin %s declares credentials or settings but no vault is available", h.manifest.ID)}
	}
	values, absent, err := h.vault.ResolveSpawnValues(ctx, refs)
	if err != nil {
		return nil, &vaultEnvError{pluginID: h.manifest.ID, err: fmt.Errorf("plugin %s cannot resolve its stored values: %w", h.manifest.ID, err)}
	}
	missing := make([]string, 0, len(absent))
	for _, ref := range absent {
		decl, ok := h.manifest.declarationFor(ref)
		if !ok {
			missing = append(missing, fmt.Sprintf("%s/%s", ref.App, ref.Name))
			continue
		}
		if decl.Kind == model.VaultKindSetting && decl.Default != "" {
			env = append(env, ref.Env+"="+decl.Default)
			continue
		}
		if decl.Required {
			missing = append(missing, fmt.Sprintf("%s/%s (%s)", ref.App, ref.Name, ref.Env))
		}
	}
	if len(missing) > 0 {
		return nil, &vaultEnvError{pluginID: h.manifest.ID, err: fmt.Errorf("plugin %s requires stored values that are absent: %s; store them and the next call starts the plugin", h.manifest.ID, strings.Join(missing, ", "))}
	}

	valueKeys := make([]string, 0, len(values))
	for k := range values {
		valueKeys = append(valueKeys, k)
	}
	sort.Strings(valueKeys)
	for _, k := range valueKeys {
		env = append(env, k+"="+values[k])
	}
	// The refs this generation actually resolved are what a later revoke is judged
	// against: the child holds these values for as long as this generation lives,
	// whatever a dynamic apps handshake reports afterwards.
	h.injectedRefs = refs
	return env, nil
}

// setVault attaches the Core vault capability to this host. It is set once, before the
// process is first started.
func (h *ExternalPluginHost) setVault(v model.VaultAccess) {
	h.mu.Lock()
	h.vault = v
	h.mu.Unlock()
}

// invalidateVault stops a process that was started with values that no longer apply.
// The stop is the whole point of revoking: a child that keeps running keeps its copy of
// the environment, so deleting the record alone would leave the old value in use.
// Stopping the plugin process is not a session decision: Harness sessions it once
// launched are registered with Core and keep their own lifecycle.
func (h *ExternalPluginHost) invalidateVault() {
	h.mu.Lock()
	h.vaultStale = true
	live := h.state == hostRunning || h.state == hostStarting
	h.mu.Unlock()
	if live {
		_ = h.Stop()
	}
}

// ensureFresh re-spawns a host that a vault change stopped. A plugin the operator
// disabled is never resurrected: Start already returns without spawning it.
func (h *ExternalPluginHost) ensureFresh(ctx context.Context) error {
	h.mu.Lock()
	stale := h.vaultStale
	h.mu.Unlock()
	if !stale {
		return nil
	}
	return h.Start(ctx)
}

// vaultStopTarget reports whether a change to appID's stored values must stop this
// host. A process is judged by the refs its own generation actually resolved at
// spawn time — never by the current catalog: a dynamic apps handshake may replace
// the app list, but the child it already started still holds those values. A
// declarative host has no child at all, so its current catalog entry is the only
// fact.
func (h *ExternalPluginHost) vaultStopTarget(appID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.manifest.Command == "" {
		for _, app := range h.cachedApps {
			if app.ID == appID {
				return true
			}
		}
		return false
	}
	if h.state != hostRunning && h.state != hostStarting {
		return false
	}
	for _, ref := range h.injectedRefs {
		if ref.App == appID {
			return true
		}
	}
	return false
}

// holdsVaultValues reports whether a live child of this host was started with
// values resolved from the vault. A vault that can no longer be trusted must stop
// exactly these processes: their environment still holds values the store no
// longer vouches for.
func (h *ExternalPluginHost) holdsVaultValues() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.manifest.Command == "" || len(h.injectedRefs) == 0 {
		return false
	}
	return h.state == hostRunning || h.state == hostStarting
}

// declarations lists every vault name this plugin's Apps declare.
func (h *ExternalPluginHost) declarations() []model.VaultDeclaration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []model.VaultDeclaration
	for _, app := range h.cachedApps {
		out = append(out, app.VaultDeclarations()...)
	}
	return out
}

// VaultDeclarations lists the names one App declares together with whether a value is
// stored. Metadata only: a value is never part of this answer.
//
// A name the vault still holds after its declaration disappeared from the manifest is
// reported as an orphan (no env, no default) instead of being hidden, so an operator
// can see and revoke a value whose plugin no longer uses it.
func (r *Registry) VaultDeclarations(ctx context.Context, appID string) ([]model.VaultDeclaration, error) {
	r.mu.RLock()
	compiled, ok := r.compiled[appID]
	vault := r.vault
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown app %q", appID)
	}

	out := compiled.App.VaultDeclarations()
	if vault == nil {
		return out, nil
	}
	entries, err := vault.Entries(ctx, appID)
	if err != nil {
		return nil, err
	}
	stored := make(map[string]model.VaultEntry, len(entries))
	for _, e := range entries {
		stored[e.Name] = e
	}
	index := make(map[string]int, len(out))
	for i := range out {
		index[out[i].Name] = i
		if e, has := stored[out[i].Name]; has {
			if e.Deleted {
				// A revoked name is not present, but its tombstone revision is what a
				// re-save must be compare-and-set against. Publishing it keeps "save
				// after revoke" possible without weakening the CAS contract: a stale
				// client still needs the revision the store actually holds.
				out[i].TombstoneRev = e.Rev
				continue
			}
			out[i].Present = true
			out[i].Rev = e.Rev
			out[i].UpdatedAt = e.UpdatedAt
			// A stored record whose kind the manifest no longer declares under the
			// same name is surfaced explicitly: the operator sees the mismatch
			// instead of a declaration view that silently disagrees with the file.
			out[i].KindConflict = e.Kind != out[i].Kind
		}
	}
	orphans := make([]model.VaultDeclaration, 0, len(entries))
	for _, e := range entries {
		if _, declared := index[e.Name]; declared {
			continue
		}
		orphan := model.VaultDeclaration{App: appID, Name: e.Name, Kind: e.Kind, UpdatedAt: e.UpdatedAt, Present: !e.Deleted}
		if e.Deleted {
			// A tombstone orphan keeps its revision in TombstoneRev, never in Rev:
			// there is no stored value, and the revision names the CAS boundary.
			orphan.TombstoneRev = e.Rev
		} else {
			orphan.Rev = e.Rev
		}
		orphans = append(orphans, orphan)
	}
	sort.Slice(orphans, func(i, j int) bool { return orphans[i].Name < orphans[j].Name })
	return append(out, orphans...), nil
}

// PutVaultValue stores one declared value. A name must be declared by the App in its
// plugin manifest: storing a value nothing declares would be a secret with no consumer
// and no way to be injected, which is exactly the kind of silent misconfiguration this
// refuses. The commit is a compare-and-set on expectedRev.
func (r *Registry) PutVaultValue(ctx context.Context, appID, name, value string, expectedRev uint64) (model.VaultDeclaration, error) {
	if !model.AccessContextFrom(ctx).Management {
		return model.VaultDeclaration{}, model.ErrVaultForbidden
	}
	r.mu.RLock()
	compiled, ok := r.compiled[appID]
	vault := r.vault
	r.mu.RUnlock()
	if !ok {
		return model.VaultDeclaration{}, fmt.Errorf("unknown app %q", appID)
	}
	if vault == nil {
		return model.VaultDeclaration{}, fmt.Errorf("no vault is configured; credentials cannot be stored")
	}
	decl, declared := compiled.App.VaultDeclaration(name)
	if !declared {
		return model.VaultDeclaration{}, fmt.Errorf("%w: app %q does not declare %q; credentials and settings must be declared by the App in its plugin manifest", model.ErrVaultUnknown, appID, name)
	}

	entry, err := vault.Put(ctx, appID, name, decl.Kind, value, expectedRev)
	if err != nil {
		return model.VaultDeclaration{}, err
	}
	// A process started earlier holds the previous environment; stop it so the next
	// call re-resolves. This runs after the commit: the new value is already durable.
	r.invalidateVaultApp(appID)

	decl.Present = true
	decl.Rev = entry.Rev
	decl.UpdatedAt = entry.UpdatedAt
	return decl, nil
}

// RemoveVaultValue revokes one stored value. Revoking is the only way to make a
// credential absent again; there is no "empty value" state.
func (r *Registry) RemoveVaultValue(ctx context.Context, appID, name string, expectedRev uint64) (model.VaultEntry, error) {
	if !model.AccessContextFrom(ctx).Management {
		return model.VaultEntry{}, model.ErrVaultForbidden
	}
	r.mu.RLock()
	vault := r.vault
	_, known := r.compiled[appID]
	r.mu.RUnlock()
	if !known {
		return model.VaultEntry{}, fmt.Errorf("unknown app %q", appID)
	}
	if vault == nil {
		return model.VaultEntry{}, fmt.Errorf("no vault is configured; credentials cannot be revoked")
	}

	entry, err := vault.Remove(ctx, appID, name, expectedRev)
	if err != nil {
		return model.VaultEntry{}, err
	}
	r.invalidateVaultApp(appID)
	return entry, nil
}

// RevealVaultValue returns one value to an explicit human action. It is management
// only, exactly like the Inbox credential reveal: the value is returned to the caller
// that asked, and it is never written to an event, a tool result, a log line or an
// error body.
func (r *Registry) RevealVaultValue(ctx context.Context, appID, name string) (string, error) {
	if !model.AccessContextFrom(ctx).Management {
		return "", model.ErrVaultForbidden
	}
	r.mu.RLock()
	vault := r.vault
	_, known := r.compiled[appID]
	r.mu.RUnlock()
	if !known {
		return "", fmt.Errorf("unknown app %q", appID)
	}
	if vault == nil {
		return "", fmt.Errorf("no vault is configured")
	}
	return vault.Value(ctx, appID, name)
}

// invalidateVaultApp stops every plugin process that could be holding a value of this
// App. Processes of other plugins are untouched, and no session, trigger or stored
// event is affected.
func (r *Registry) invalidateVaultApp(appID string) {
	r.mu.RLock()
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		hosts = append(hosts, h)
	}
	r.mu.RUnlock()

	for _, h := range hosts {
		if h.vaultStopTarget(appID) {
			h.invalidateVault()
		}
	}
}

// stopProcessesHoldingVaultValues stops every child whose environment was resolved
// from the vault. It is the seal listener: once the store can no longer be trusted
// (sealed, unknown commit outcome or closed), a running process keeps using values
// nobody can vouch for, so it is stopped exactly like a revoke stops its declaring
// process. Sessions, triggers and stored events are untouched.
func (r *Registry) stopProcessesHoldingVaultValues() {
	r.mu.RLock()
	hosts := make([]*ExternalPluginHost, 0, len(r.hosts))
	for _, h := range r.hosts {
		hosts = append(hosts, h)
	}
	r.mu.RUnlock()
	for _, h := range hosts {
		if h.holdsVaultValues() {
			h.invalidateVault()
		}
	}
}
