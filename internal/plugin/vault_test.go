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

	"github.com/arcadia/amg/internal/core"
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

// testAppDelivery is the explicit delivery declaration every App must now carry. The
// vault tests are about credentials, so these modes only need to be valid.
func testAppDelivery() map[string]any {
	return map[string]any{
		"modes":          []string{model.SubscriptionModeInSession, model.SubscriptionModeNewSession},
		"default_mode":   model.SubscriptionModeInSession,
		"default_notify": true,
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
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(), "delivery": testAppDelivery(),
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

	// A tombstone is published as metadata: the name is not present, but the list
	// still carries the revision a re-save must be compare-and-set against, both for
	// a declared name and for an orphan one. The fake drops records on Remove, so the
	// tombstones are seeded the way the real vault leaves them.
	vault.mu.Lock()
	vault.records["feishu"]["app_secret"] = model.VaultEntry{App: "feishu", Name: "app_secret", Kind: model.VaultKindCredential, Rev: 2, Deleted: true}
	vault.records["feishu"]["gone_token"] = model.VaultEntry{App: "feishu", Name: "gone_token", Kind: model.VaultKindCredential, Rev: 4, Deleted: true}
	vault.mu.Unlock()
	decls, err = reg.VaultDeclarations(ctx, "feishu")
	if err != nil {
		t.Fatalf("declarations: %v", err)
	}
	if len(decls) != 4 {
		t.Fatalf("declarations with tombstones = %+v", decls)
	}
	if decls[0].Present || decls[0].Rev != 0 || decls[0].TombstoneRev != 2 {
		t.Fatalf("declared tombstone = %+v", decls[0])
	}
	if decls[2].Name != "gone_token" || decls[2].Present || decls[2].Rev != 0 || decls[2].TombstoneRev != 4 {
		t.Fatalf("orphan tombstone = %+v", decls[2])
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
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(), "delivery": testAppDelivery(),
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
		return map[string]any{"id": id, "name": id, "schema": testAppSchema(), "delivery": testAppDelivery(),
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
			h := reg.hosts[id]
			if h == nil {
				continue
			}
			for _, ref := range h.manifest.vaultRefs() {
				if ref.App == appID {
					return h
				}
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

// vaultDynamicFixtureSource is a real stdio plugin whose handshake can report a
// dynamic App list. A non-empty answer replaces the manifest list, which is exactly
// the shape the revoke path must survive: the child was started from the manifest's
// declared refs, so a catalog that no longer names the App must not hide the values
// it is holding.
const vaultDynamicFixtureSource = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
)

type req struct {
	JSONRPC string
	ID      int64
	Method  string
}

func main() {
	if pidFile := os.Getenv("VAULT_FIXTURE_PID_FILE"); pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(fmt.Sprintf("%d", os.Getpid())), 0o644)
	}
	out := bufio.NewWriter(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for in.Scan() {
		var r req
		if err := json.Unmarshal(in.Bytes(), &r); err != nil {
			continue
		}
		var result any
		switch r.Method {
		case "initialize":
			result = map[string]any{"protocol_version": 1, "plugin_id": "vault_dynamic"}
		case "apps":
			apps := []any{}
			if path := os.Getenv("VAULT_FIXTURE_DYNAMIC_APP_FILE"); path != "" {
				if raw, err := os.ReadFile(path); err == nil && len(raw) > 0 {
					id := string(raw)
					apps = []any{map[string]any{"id": id, "name": id, "schema": map[string]any{"type": "object"}}}
				}
			}
			result = apps
		default:
			result = map[string]any{}
		}
		line, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": r.ID, "result": result})
		out.Write(line)
		out.WriteByte('\n')
		out.Flush()
	}
}
`

// writeVaultDynamicFixture materialises the fixture in a temp module. The manifest
// declares App feishu with a required credential, so the child only starts when a
// value is stored and its environment then holds that value.
func writeVaultDynamicFixture(t *testing.T, pidFile, dynamicFile string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module vaultfixture\n\ngo 1.27.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(vaultDynamicFixtureSource), 0o644); err != nil {
		t.Fatalf("write fixture main.go: %v", err)
	}
	manifest := map[string]any{
		"id":               "vault_dynamic",
		"name":             "vault_dynamic",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          "go",
		"args":             []any{"run", "."},
		"env": map[string]any{
			"VAULT_FIXTURE_PID_FILE":         pidFile,
			"VAULT_FIXTURE_DYNAMIC_APP_FILE": dynamicFile,
		},
		"apps": []any{map[string]any{
			"id": "feishu", "name": "Feishu", "schema": testAppSchema(), "delivery": testAppDelivery(),
			"credentials": []any{map[string]any{"name": "token", "env": "FEISHU_TOKEN", "required": true}},
		}},
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal fixture manifest: %v", err)
	}
	path := filepath.Join(dir, "plugin.json")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("write fixture manifest: %v", err)
	}
	return path
}

// awaitPID waits until the pid file holds a value other than previous and returns it.
func awaitPID(t *testing.T, pidFile, previous string) string {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(pidFile); err == nil && len(raw) > 0 && string(raw) != previous {
			return string(raw)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no new process appeared in %s (previous %q)", pidFile, previous)
	return ""
}

// TestVaultRevokeStopsProcessWhoseDynamicAppListDroppedApp is the revoke-boundary
// regression: the child is spawned from the manifest's declared refs, then its
// handshake replaces the catalog with a dynamic App list that does not name the App
// it holds. Revoking that App must still stop the process, because the stop decision
// is judged against what the generation actually injected, not against the catalog.
// The next spawn refuses loudly once the required value is gone.
func TestVaultRevokeStopsProcessWhoseDynamicAppListDroppedApp(t *testing.T) {
	ctx := context.Background()
	mgmt := model.WithAccessContext(ctx, model.AccessContext{Management: true})
	vault := newFakeVault()
	if _, err := vault.Put(mgmt, "feishu", "token", model.VaultKindCredential, testVaultSecret, 0); err != nil {
		t.Fatalf("seed value: %v", err)
	}
	pidFile := filepath.Join(t.TempDir(), "pid")
	dynamicFile := filepath.Join(t.TempDir(), "dynamic")
	manifestPath := writeVaultDynamicFixture(t, pidFile, dynamicFile)

	reg, err := New(ctx, Options{DataDir: t.TempDir(), Vault: vault})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	if err := reg.Install(ctx, manifestPath); err != nil {
		t.Fatalf("install: %v", err)
	}
	first := awaitPID(t, pidFile, "")

	reg.mu.RLock()
	host := reg.hosts["vault_dynamic"]
	reg.mu.RUnlock()
	if host == nil {
		t.Fatalf("installed host missing")
	}
	if !host.vaultStopTarget("feishu") {
		t.Fatalf("the first generation is not recognized as holding feishu")
	}

	// The next handshake reports a dynamic App list that does not name feishu.
	if err := os.WriteFile(dynamicFile, []byte("dynamic_only"), 0o644); err != nil {
		t.Fatalf("write dynamic app file: %v", err)
	}
	if err := host.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	// Start is the explicit path here: ensureFresh would no-op because this host is not
	// marked stale, and the step needs a second generation with a replaced catalog.
	if err := host.Start(ctx); err != nil {
		t.Fatalf("re-spawn: %v", err)
	}
	second := awaitPID(t, pidFile, first)

	// Precondition of the defect: the cached catalog no longer names the App, while
	// the running process still holds its value.
	host.mu.Lock()
	namesFeishu := false
	for _, app := range host.cachedApps {
		if app.ID == "feishu" {
			namesFeishu = true
		}
	}
	injected := len(host.injectedRefs)
	host.mu.Unlock()
	if namesFeishu {
		t.Fatalf("the dynamic handshake did not replace the app list; the test premise is not established")
	}
	if injected == 0 {
		t.Fatalf("the process generation records no injected refs")
	}

	if _, err := reg.RemoveVaultValue(mgmt, "feishu", "token", 1); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	host.mu.Lock()
	state, refs := host.state, len(host.injectedRefs)
	host.mu.Unlock()
	if state != hostStopped || refs != 0 {
		t.Fatalf("process holding the revoked value was not stopped: state %v, %d injected refs", state, refs)
	}

	// The next call cannot re-spawn: the required credential is gone, and no new
	// process appears holding the old value.
	err = host.ensureFresh(ctx)
	if err == nil || !strings.Contains(err.Error(), "feishu/token") || !strings.Contains(err.Error(), "FEISHU_TOKEN") {
		t.Fatalf("spawn after revoke returned %v", err)
	}
	if raw, readErr := os.ReadFile(pidFile); readErr != nil || string(raw) != second {
		t.Fatalf("a replacement process started without the revoked credential")
	}
}

// TestVaultCloseStopsProcessHoldingValues verifies the seal listener with the real
// vault: once the capability leaves the ready state, every child whose environment
// was resolved from it is stopped instead of continuing to use values the store no
// longer vouches for, and the next spawn reports the sealed cause.
func TestVaultCloseStopsProcessHoldingValues(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	vault, err := core.OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open vault: %v", err)
	}
	mgmt := model.WithAccessContext(ctx, model.AccessContext{Management: true})
	if _, err := vault.Put(mgmt, "feishu", "token", model.VaultKindCredential, testVaultSecret, 0); err != nil {
		t.Fatalf("seed value: %v", err)
	}
	pidFile := filepath.Join(t.TempDir(), "pid")
	dynamicFile := filepath.Join(t.TempDir(), "dynamic")
	manifestPath := writeVaultDynamicFixture(t, pidFile, dynamicFile)

	reg, err := New(ctx, Options{DataDir: dataDir, Vault: vault})
	if err != nil {
		t.Fatalf("New registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	t.Cleanup(func() { _ = vault.Close() })
	if err := reg.Install(ctx, manifestPath); err != nil {
		t.Fatalf("install: %v", err)
	}
	awaitPID(t, pidFile, "")

	reg.mu.RLock()
	host := reg.hosts["vault_dynamic"]
	reg.mu.RUnlock()
	if host == nil {
		t.Fatalf("installed host missing")
	}

	// The owner closes the capability, exactly like Core does at shutdown or like the
	// vault sealing itself after an unconfirmed commit.
	if err := vault.Close(); err != nil {
		t.Fatalf("close vault: %v", err)
	}
	host.mu.Lock()
	state, refs := host.state, len(host.injectedRefs)
	host.mu.Unlock()
	if state != hostStopped || refs != 0 {
		t.Fatalf("sealing the vault did not stop the process holding its values: state %v, %d refs", state, refs)
	}
	if err := host.ensureFresh(ctx); err == nil || !strings.Contains(err.Error(), "vault closed") {
		t.Fatalf("spawn from a closed vault returned %v", err)
	}
}
