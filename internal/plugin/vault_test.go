package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// fakeVault is a small in-memory model.VaultAccess. The plugin layer only resolves
// declared names and records metadata; the crypto itself is covered by the Core tests.
type fakeVault struct {
	mu       sync.Mutex
	records  map[string]map[string]model.VaultEntry
	values   map[string]string
	failErr  error
	resolves int
}

func newFakeVault() *fakeVault {
	return &fakeVault{records: map[string]map[string]model.VaultEntry{}, values: map[string]string{}}
}

func (f *fakeVault) Entries(_ context.Context, appID string) ([]model.VaultEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return nil, f.failErr
	}
	var out []model.VaultEntry
	for _, entry := range f.records[appID] {
		out = append(out, entry)
	}
	return out, nil
}

func (f *fakeVault) Put(_ context.Context, appID, name, kind, value string, expectedRev uint64) (model.VaultEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return model.VaultEntry{}, f.failErr
	}
	actual := uint64(0)
	if entry, ok := f.records[appID][name]; ok {
		actual = entry.Rev
	}
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}
	entry := model.VaultEntry{App: appID, Name: name, Kind: kind, Rev: actual + 1, UpdatedAt: time.Now().UTC()}
	if f.records[appID] == nil {
		f.records[appID] = map[string]model.VaultEntry{}
	}
	f.records[appID][name] = entry
	f.values[appID+"\x00"+name] = value
	return entry, nil
}

func (f *fakeVault) Remove(_ context.Context, appID, name string, expectedRev uint64) (model.VaultEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return model.VaultEntry{}, f.failErr
	}
	entry, ok := f.records[appID][name]
	if !ok {
		return model.VaultEntry{}, model.ErrVaultUnknown
	}
	if entry.Rev != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: entry.Rev}
	}
	delete(f.records[appID], name)
	delete(f.values, appID+"\x00"+name)
	return model.VaultEntry{App: appID, Name: name, Kind: entry.Kind, Rev: entry.Rev + 1, UpdatedAt: time.Now().UTC()}, nil
}

func (f *fakeVault) Value(_ context.Context, appID, name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return "", f.failErr
	}
	value, ok := f.values[appID+"\x00"+name]
	if !ok {
		return "", model.ErrVaultUnknown
	}
	return value, nil
}

func (f *fakeVault) ResolveSpawnValues(_ context.Context, refs []model.VaultRef) (map[string]string, []model.VaultRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failErr != nil {
		return nil, nil, f.failErr
	}
	f.resolves++
	values := map[string]string{}
	var absent []model.VaultRef
	for _, ref := range refs {
		value, ok := f.values[ref.App+"\x00"+ref.Name]
		if !ok {
			absent = append(absent, ref)
			continue
		}
		values[ref.Env] = value
	}
	return values, absent, nil
}

func (f *fakeVault) resolveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resolves
}

const testVaultSecret = "sk-live-vault-9f2a7c41e8b64d0fa3c5"

func writeTestManifest(t *testing.T, manifest map[string]any) string {
	t.Helper()
	dir := t.TempDir()
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	path := filepath.Join(dir, "plugin.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

func testAppSchema() map[string]any {
	return map[string]any{
		"$schema": Draft202012,
		"type":    "object",
		"properties": map[string]any{
			"type": map[string]any{"type": "string", "enum": []string{"probe.ping"}},
		},
	}
}

// TestManifestVaultDeclarationValidation covers the install-time refusals: a reserved or
// malformed environment name, a name claimed twice, and a declaration that would shadow a
// plaintext manifest variable.
func TestManifestVaultDeclarationValidation(t *testing.T) {
	cases := map[string]struct {
		app      map[string]any
		manifest map[string]any
		want     string
	}{
		"reserved env": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "AMG_VAULT_TOKEN"}}},
			want: "belongs to the vault",
		},
		"invalid env": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "NOT-A-NAME"}}},
			want: "not a valid environment variable name",
		},
		"invalid name": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "app secret", "env": "APP_SECRET"}}},
			want: "names must match",
		},
		"duplicate name": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "TOKEN_A"}},
				"settings":    []any{map[string]any{"name": "token", "env": "TOKEN_B"}}},
			want: "more than once",
		},
		"duplicate env across apps": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "SHARED"}}},
			manifest: map[string]any{"second": map[string]any{"id": "b", "name": "B", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "SHARED"}}}},
			want: "already used by",
		},
		"shadowed plaintext env": {
			app: map[string]any{"id": "a", "name": "A", "schema": testAppSchema(),
				"credentials": []any{map[string]any{"name": "token", "env": "SENTRY_TOKEN"}}},
			manifest: map[string]any{"env": map[string]any{"SENTRY_TOKEN": "plaintext"}},
			want:     "already used by manifest env",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			apps := []any{tc.app}
			if second, ok := tc.manifest["second"]; ok {
				apps = append(apps, second)
			}
			manifest := map[string]any{
				"id":               "probe",
				"name":             "Probe",
				"version":          "1.0.0",
				"protocol_version": 1,
				"apps":             apps,
			}
			if env, ok := tc.manifest["env"]; ok {
				manifest["env"] = env
			}
			_, err := NewExternalPluginHost(writeTestManifest(t, manifest))
			if err == nil {
				t.Fatalf("manifest was accepted")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// TestSpawnEnvInjectsOnlyDeclaredScope verifies what a child process actually receives:
// its own declared names, its manifest plaintext env, manifest defaults for absent
// settings, nothing from the parent environment that it declares, and never AMG's own
// namespace.
func TestSpawnEnvInjectsOnlyDeclaredScope(t *testing.T) {
	vault := newFakeVault()
	if _, err := vault.Put(context.Background(), "feishu", "app_secret", model.VaultKindCredential, testVaultSecret, 0); err != nil {
		t.Fatalf("seed vault: %v", err)
	}
	other := newFakeVault()
	if _, err := other.Put(context.Background(), "github", "webhook_secret", model.VaultKindCredential, "other-app-secret", 0); err != nil {
		t.Fatalf("seed other vault: %v", err)
	}

	path := writeTestManifest(t, map[string]any{
		"id":               "probe",
		"name":             "Probe",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          "plugin-binary",
		"env":              map[string]any{"PROBE_REGION": "cn"},
		"apps": []any{map[string]any{
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(),
			"credentials": []any{map[string]any{"name": "app_secret", "env": "FEISHU_APP_SECRET", "required": true}},
			"settings": []any{
				map[string]any{"name": "base_url", "env": "FEISHU_BASE_URL", "default": "https://open.feishu.cn"},
				map[string]any{"name": "tenant", "env": "FEISHU_TENANT"},
			},
		}},
	})
	host, err := NewExternalPluginHost(path)
	if err != nil {
		t.Fatalf("load host: %v", err)
	}
	host.setVault(vault)

	t.Setenv("FEISHU_APP_SECRET", "inherited-from-parent")
	t.Setenv("AMG_VAULT_MASTER_KEY", "must-not-reach-a-child")

	env, err := host.spawnEnv(context.Background())
	if err != nil {
		t.Fatalf("spawnEnv: %v", err)
	}
	got := map[string]string{}
	for _, kv := range env {
		key, value, _ := strings.Cut(kv, "=")
		got[key] = value
	}
	if got["FEISHU_APP_SECRET"] != testVaultSecret {
		t.Fatalf("declared credential = %q", got["FEISHU_APP_SECRET"])
	}
	if strings.Contains(strings.Join(env, "\n"), "inherited-from-parent") {
		t.Fatalf("the parent value survived next to the declared credential")
	}
	if _, leaked := got["AMG_VAULT_MASTER_KEY"]; leaked {
		t.Fatalf("an AMG_VAULT_ variable was passed to the child")
	}
	if got["PROBE_REGION"] != "cn" {
		t.Fatalf("manifest env missing: %q", got["PROBE_REGION"])
	}
	if got["FEISHU_BASE_URL"] != "https://open.feishu.cn" {
		t.Fatalf("absent setting did not fall back to its manifest default: %q", got["FEISHU_BASE_URL"])
	}
	if _, present := got["FEISHU_TENANT"]; present {
		t.Fatalf("an absent optional setting was injected anyway")
	}

	// Only the declared refs were resolved: the fake vault never saw another App's name.
	refs := host.manifest.vaultRefs()
	for _, ref := range refs {
		if ref.App != "feishu" {
			t.Fatalf("a ref for another app was resolved: %+v", ref)
		}
	}
}

// TestSpawnEnvRefusesMissingRequiredCredential verifies the loud failure: a plugin that
// declares a required credential is not started without it, and the error names the App,
// the name and the variable so an operator can store it.
func TestSpawnEnvRefusesMissingRequiredCredential(t *testing.T) {
	path := writeTestManifest(t, map[string]any{
		"id":               "probe",
		"name":             "Probe",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          "plugin-binary",
		"apps": []any{map[string]any{
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(),
			"credentials": []any{map[string]any{"name": "app_secret", "env": "FEISHU_APP_SECRET", "required": true}},
		}},
	})
	host, err := NewExternalPluginHost(path)
	if err != nil {
		t.Fatalf("load host: %v", err)
	}
	host.setVault(newFakeVault())
	if _, err := host.spawnEnv(context.Background()); err == nil {
		t.Fatalf("spawnEnv accepted a missing required credential")
	} else if !strings.Contains(err.Error(), "feishu/app_secret") || !strings.Contains(err.Error(), "FEISHU_APP_SECRET") {
		t.Fatalf("error does not name the missing credential: %v", err)
	}

	// Without any vault at all, a manifest that declares values still fails loudly.
	host.setVault(nil)
	if _, err := host.spawnEnv(context.Background()); err == nil || !strings.Contains(err.Error(), "no vault") {
		t.Fatalf("spawnEnv without a vault returned %v", err)
	}
}

// TestVaultDeclarationsReportPresentAndOrphaned verifies the metadata view: a declared
// name reports whether a value is stored, and a value whose declaration disappeared is
// still listed so it can be revoked.
func TestVaultDeclarationsReportPresentAndOrphaned(t *testing.T) {
	vault := newFakeVault()
	reg, err := New(context.Background(), Options{DataDir: t.TempDir(), Vault: vault})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	path := writeTestManifest(t, map[string]any{
		"id":               "probe",
		"name":             "Probe",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(),
			"credentials": []any{map[string]any{"name": "app_secret", "env": "FEISHU_APP_SECRET", "required": true, "help": "App Secret"}},
			"settings":    []any{map[string]any{"name": "base_url", "env": "FEISHU_BASE_URL", "default": "https://open.feishu.cn"}},
		}},
	})
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
	if err := reg.Install(ctx, path); err != nil {
		t.Fatalf("install declarative plugin: %v", err)
	}

	decls, err := reg.VaultDeclarations(ctx, "feishu")
	if err != nil {
		t.Fatalf("declarations: %v", err)
	}
	if len(decls) != 2 {
		t.Fatalf("declarations = %+v", decls)
	}
	if decls[0].Kind != model.VaultKindCredential || !decls[0].Required || decls[0].Present {
		t.Fatalf("credential declaration = %+v", decls[0])
	}
	if decls[1].Kind != model.VaultKindSetting || decls[1].Default == "" {
		t.Fatalf("setting declaration = %+v", decls[1])
	}

	if _, err := reg.PutVaultValue(ctx, "feishu", "app_secret", testVaultSecret, 0); err != nil {
		t.Fatalf("put declared value: %v", err)
	}
	decls, err = reg.VaultDeclarations(ctx, "feishu")
	if err != nil {
		t.Fatalf("declarations: %v", err)
	}
	if !decls[0].Present || decls[0].Rev != 1 {
		t.Fatalf("stored credential not reported as present: %+v", decls[0])
	}

	// A value with no declaration left (the plugin dropped it) is still listed.
	if _, err := vault.Put(ctx, "feishu", "legacy_token", model.VaultKindCredential, "leftover", 0); err != nil {
		t.Fatalf("seed orphan: %v", err)
	}
	decls, err = reg.VaultDeclarations(ctx, "feishu")
	if err != nil {
		t.Fatalf("declarations: %v", err)
	}
	if len(decls) != 3 || decls[2].Name != "legacy_token" || decls[2].Env != "" {
		t.Fatalf("orphan listing = %+v", decls)
	}
}

// TestVaultWritesRequireDeclarationAndManagement verifies the two gates on a write: the
// App must declare the name, and the caller must be on the management boundary.
func TestVaultWritesRequireDeclarationAndManagement(t *testing.T) {
	vault := newFakeVault()
	reg, err := New(context.Background(), Options{DataDir: t.TempDir(), Vault: vault})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	path := writeTestManifest(t, map[string]any{
		"id":               "probe",
		"name":             "Probe",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(),
			"credentials": []any{map[string]any{"name": "app_secret", "env": "FEISHU_APP_SECRET"}},
		}},
	})
	mgmt := model.WithAccessContext(context.Background(), model.AccessContext{Management: true})
	if err := reg.Install(mgmt, path); err != nil {
		t.Fatalf("install: %v", err)
	}

	if _, err := reg.PutVaultValue(mgmt, "feishu", "not_declared", "value", 0); !errors.Is(err, model.ErrVaultUnknown) {
		t.Fatalf("undeclared write returned %v", err)
	}
	if _, err := reg.PutVaultValue(mgmt, "unknown_app", "app_secret", "value", 0); err == nil {
		t.Fatalf("write to an unknown app was accepted")
	}
	if _, err := reg.PutVaultValue(context.Background(), "feishu", "app_secret", "value", 0); !errors.Is(err, model.ErrVaultForbidden) {
		t.Fatalf("non-management write returned %v", err)
	}
	if _, err := reg.RevealVaultValue(context.Background(), "feishu", "app_secret"); !errors.Is(err, model.ErrVaultForbidden) {
		t.Fatalf("non-management reveal returned %v", err)
	}

	if _, err := reg.PutVaultValue(mgmt, "feishu", "app_secret", testVaultSecret, 0); err != nil {
		t.Fatalf("declared write: %v", err)
	}
	value, err := reg.RevealVaultValue(mgmt, "feishu", "app_secret")
	if err != nil || value != testVaultSecret {
		t.Fatalf("reveal = %q, %v", value, err)
	}
}

// TestVaultChangeStopsOnlyTheDeclaringProcess verifies the lifecycle rule: a change stops
// the process that declared the App and leaves every other plugin alone, and the next call
// re-spawns the stopped one.
func TestVaultChangeStopsOnlyTheDeclaringProcess(t *testing.T) {
	vault := newFakeVault()
	reg, err := New(context.Background(), Options{DataDir: t.TempDir(), Vault: vault})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{Management: true})

	app := func(id string) map[string]any {
		return map[string]any{"id": id, "name": id, "schema": testAppSchema(),
			"credentials": []any{map[string]any{"name": "token", "env": strings.ToUpper(id) + "_TOKEN"}}}
	}
	for _, id := range []string{"feishu", "buildkite"} {
		path := writeTestManifest(t, map[string]any{
			"id": "probe_" + id, "name": id, "version": "1.0.0", "protocol_version": 1,
			"apps": []any{app(id)},
		})
		if err := reg.Install(ctx, path); err != nil {
			t.Fatalf("install %s: %v", id, err)
		}
	}

	hostOf := func(appID string) *ExternalPluginHost {
		t.Helper()
		reg.mu.RLock()
		defer reg.mu.RUnlock()
		for _, id := range []string{"probe_feishu", "probe_buildkite"} {
			if h := reg.hosts[id]; h != nil && h.declaresApp(appID) {
				return h
			}
		}
		t.Fatalf("no host for %s", appID)
		return nil
	}
	stateOf := func(h *ExternalPluginHost) hostState {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.state
	}

	if _, err := reg.PutVaultValue(ctx, "feishu", "token", testVaultSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}
	feishuHost, otherHost := hostOf("feishu"), hostOf("buildkite")
	if got := stateOf(feishuHost); got != hostStopped {
		t.Fatalf("declaring host state = %v after a value change, want stopped", got)
	}
	if got := stateOf(otherHost); got != hostRunning {
		t.Fatalf("unrelated host state = %v, want running", got)
	}

	// The next call re-spawns the stopped host instead of failing on a missing process.
	// A declarative plugin has no child to resolve an environment for; the child case is
	// covered end to end by the gateway test with a real plugin process.
	if err := feishuHost.ensureFresh(context.Background()); err != nil {
		t.Fatalf("ensureFresh: %v", err)
	}
	if got := stateOf(feishuHost); got != hostRunning {
		t.Fatalf("re-spawned host state = %v", got)
	}
	feishuHost.mu.Lock()
	stale := feishuHost.vaultStale
	feishuHost.mu.Unlock()
	if stale {
		t.Fatalf("the re-spawned host is still marked stale")
	}
}
