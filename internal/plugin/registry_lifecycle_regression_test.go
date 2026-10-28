package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// fixturePluginSource is a real stdio JSON-RPC 2.0 provider whose execution
// targets are decided at handshake time and whose initialize answer can be held
// behind a gate file. Both make the final-claim and lifecycle boundaries
// observable from a test instead of inferred from timing.
const fixturePluginSource = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"time"
)

type req struct {
	JSONRPC string
	ID      int64
	Method  string
}

func main() {
	if pidFile := os.Getenv("FIXTURE_PID_FILE"); pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(fmt.Sprintf("%d", os.Getpid())), 0o644)
	}
	if gate := os.Getenv("FIXTURE_GATE_FILE"); gate != "" {
		deadline := time.Now().Add(20 * time.Second)
		for {
			if _, err := os.Stat(gate); err == nil {
				break
			}
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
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
			result = map[string]any{"protocol_version": 1, "plugin_id": "fixture"}
		case "apps":
			if declared := os.Getenv("FIXTURE_APPS_JSON"); declared != "" {
				result = json.RawMessage(declared)
			} else {
				result = []any{}
			}
		case "runtimes":
			if declared := os.Getenv("FIXTURE_RUNTIME_ID"); declared != "" {
				result = []any{map[string]any{"id": declared, "name": declared}}
			} else {
				result = []any{}
			}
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

// writeFixturePlugin materialises the fixture provider in a temp module. A
// runtimeID is declared only by the handshake, never by the manifest.
func writeFixturePlugin(t *testing.T, pluginID, appID, runtimeID, gateFile, pidFile string) string {
	t.Helper()
	return writeFixturePluginEnv(t, pluginID, appID, runtimeID, gateFile, pidFile, nil)
}

// writeFixturePluginWithApps declares its Apps only in the initialize handshake.
func writeFixturePluginWithApps(t *testing.T, pluginID, appID, appsJSON, pidFile string) string {
	t.Helper()
	return writeFixturePluginEnv(t, pluginID, appID, "", "", pidFile, map[string]string{"FIXTURE_APPS_JSON": appsJSON})
}

func writeFixturePluginEnv(t *testing.T, pluginID, appID, runtimeID, gateFile, pidFile string, extraEnv map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module fixture\n\ngo 1.27.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(fixturePluginSource), 0o644); err != nil {
		t.Fatalf("write fixture main.go: %v", err)
	}
	env := map[string]string{
		"FIXTURE_GATE_FILE":  gateFile,
		"FIXTURE_PID_FILE":   pidFile,
		"FIXTURE_RUNTIME_ID": runtimeID,
	}
	for k, v := range extraEnv {
		env[k] = v
	}
	manifest := map[string]any{
		"id":               pluginID,
		"name":             pluginID,
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          "go",
		"args":             []any{"run", "."},
		"env":              env,
		"apps": []any{map[string]any{
			"id":       appID,
			"name":     appID,
			"delivery": testDeliveryMap(),
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string"},
					"data": map[string]any{"type": "object"},
				},
			},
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

// writeRegistryState persists a state file, the way a previous run left it.
func writeRegistryState(t *testing.T, dataDir string, state StateFile) {
	t.Helper()
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "plugins.json"), raw, 0o644); err != nil {
		t.Fatalf("write state: %v", err)
	}
}

// readRegistryState reads back the state file a registry last persisted.
func readRegistryState(t *testing.T, dataDir string) StateFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dataDir, "plugins.json"))
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	var state StateFile
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("parse state: %v", err)
	}
	return state
}

// waitForFixturePID waits for the fixture child to announce its own pid, which is
// how a test knows a provider process actually exists before acting on it.
func waitForFixturePID(t *testing.T, pidFile string) int {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(pidFile); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
			pid, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
			if convErr != nil {
				t.Fatalf("parse fixture pid %q: %v", raw, convErr)
			}
			return pid
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fixture provider never announced its pid")
	return 0
}

// waitForProcessExit waits for one fixture process to be gone.
func waitForProcessExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if !pluginProcessAlive(pid) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("fixture provider %d is still alive after the registry released it", pid)
}

func pluginInfoByID(reg *Registry, id string) (model.PluginInfo, bool) {
	for _, info := range reg.Plugins() {
		if info.ID == id {
			return info, true
		}
	}
	return model.PluginInfo{}, false
}

// TestComposeInboxDefaultAddressAndRefusedTargets pins the cutover's send
// contract: a request naming no App resolves through the Inbox App, so a
// default address yields the inbox envelope with the address as its channel,
// while the removed agent_message targets (a bare session id and a
// channel:<name> broadcast) resolve to nothing and are refused instead of
// being reinterpreted.
func TestComposeInboxDefaultAddressAndRefusedTargets(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()
	req := model.SendRequest{
		Format:  "amg.message.v1",
		Target:  "session.sess_target",
		Title:   "Direct Greeting",
		Content: "hello",
		Data:    json.RawMessage(`{"opaque":true}`),
	}

	composed, err := reg.ComposeMessage(ctx, "", "sess_sender", req)
	if err != nil {
		t.Fatalf("compose without an app: %v", err)
	}
	var env InboxMessageEnvelope
	if err := json.Unmarshal(composed.Data, &env); err != nil {
		t.Fatalf("unmarshal composed data: %v", err)
	}
	if env.Format != "amg.message.v1" {
		t.Errorf("expected format amg.message.v1, got %v", env.Format)
	}
	if env.From != "sess_sender" {
		t.Errorf("expected data.from to name the sender, got %v", env.From)
	}
	if env.InboxID != "session.sess_target" {
		t.Errorf("expected data.inbox_id to name the default address, got %v", env.InboxID)
	}
	if env.Message.Content != "hello" {
		t.Errorf("expected data.message.content to carry the message, got %v", env.Message.Content)
	}
	var msgData map[string]any
	if err := json.Unmarshal(env.Message.Data, &msgData); err != nil || msgData["opaque"] != true {
		t.Errorf("expected message data to preserve caller opaque data, got %v", msgData)
	}
	if composed.AppID != InboxAppID {
		t.Errorf("expected app inbox, got %q", composed.AppID)
	}
	if composed.Type != InboxEventType {
		t.Errorf("expected inbox message type, got %q", composed.Type)
	}
	if composed.Channel != "session.sess_target" {
		t.Errorf("expected the default address channel, got %q", composed.Channel)
	}
	if composed.Source.Platform != InboxAppID || !composed.Source.Verified {
		t.Errorf("expected the default inbox source, got %+v", composed.Source)
	}

	// The removed agent_message targets are refused, not rewritten.
	for _, target := range []string{"channel:ops", "sess_target"} {
		if _, err := reg.ComposeMessage(ctx, "", "sess_sender", model.SendRequest{Format: "amg.message.v1", Target: target, Content: "x"}); err == nil {
			t.Errorf("expected target %q to be refused", target)
		}
	}
	// Naming the removed App is refused as well.
	if _, err := reg.ComposeMessage(ctx, "agent_message", "sess_sender", req); err == nil {
		t.Error("expected the removed agent_message App to be refused")
	}
	// The managed app keeps refusing unknown apps.
	if _, err := reg.ComposeMessage(ctx, "no_such_app", "sess_sender", model.SendRequest{Format: "amg.message.v1", Target: "target", Content: "x"}); err == nil {
		t.Error("expected an unknown app to be refused")
	}
}

// TestDisabledAppKeepsHistoryReadable pins the boundary of disabling an App: it
// stops future processing, but the record the App already holds stays readable -
// openly for a public App, and for the protected Inbox only with its own valid
// credential, so disabling never becomes a way around the read boundary.
func TestDisabledAppKeepsHistoryReadable(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()

	if err := reg.SetEnabled(ctx, "github", false); err != nil {
		t.Fatalf("disable a public app: %v", err)
	}
	scope, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: "github", Operation: "read"})
	if err != nil {
		t.Fatalf("a disabled public app must stay readable: %v", err)
	}
	if !scope.Unrestricted {
		t.Errorf("expected the public read scope, got %+v", scope)
	}
	for _, op := range []string{"subscribe", "publish"} {
		if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: "github", Operation: op}); !errors.Is(err, model.ErrForbidden) {
			t.Errorf("expected %s on a disabled app to be forbidden, got %v", op, err)
		}
	}

	instance, token, err := reg.Inbox().CreateInbox("Retained", "sess_owner")
	if err != nil {
		t.Fatalf("create inbox: %v", err)
	}
	if err := reg.SetEnabled(ctx, InboxAppID, false); err != nil {
		t.Fatalf("disable the inbox app: %v", err)
	}

	// No credential: the protected App's history is not readable at all.
	if _, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{App: InboxAppID, Operation: "read"}); !errors.Is(err, model.ErrUnauthorized) {
		t.Errorf("expected a missing credential to be unauthorized, got %v", err)
	}
	if _, err := reg.AuthorizeApp(model.WithAccessContext(ctx, model.AccessContext{Token: "inbt_unknown"}), model.AppAccessRequest{App: InboxAppID, Operation: "read"}); !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected an unknown credential to be forbidden, got %v", err)
	}

	// Its own credential still reads exactly its own canonical channel.
	reader := model.WithAccessContext(ctx, model.AccessContext{Token: token})
	readScope, err := reg.AuthorizeApp(reader, model.AppAccessRequest{App: InboxAppID, Operation: "read"})
	if err != nil {
		t.Fatalf("a valid credential must keep reading disabled history: %v", err)
	}
	if readScope.Unrestricted || !readScope.Retained {
		t.Errorf("expected a retained channel-scoped read, got %+v", readScope)
	}
	if len(readScope.Channels) != 1 || readScope.Channels[0] != instance.Channel {
		t.Errorf("expected only the authorized channel %q, got %v", instance.Channel, readScope.Channels)
	}

	// Subscribing is new work and stays refused while the App is disabled.
	filters := []model.Condition{{Path: "data.inbox_id", Op: "eq", Value: json.RawMessage(`"` + instance.ID + `"`)}}
	if _, err := reg.AuthorizeApp(reader, model.AppAccessRequest{
		App: InboxAppID, Operation: "subscribe", Filters: filters,
	}); !errors.Is(err, model.ErrForbidden) {
		t.Errorf("expected a disabled app to refuse new subscriptions, got %v", err)
	}

	// Re-enabling restores the very same subscription authority.
	if err := reg.SetEnabled(ctx, InboxAppID, true); err != nil {
		t.Fatalf("re-enable the inbox app: %v", err)
	}
	if scope, err := reg.AuthorizeApp(reader, model.AppAccessRequest{
		App: InboxAppID, Operation: "subscribe", Filters: filters,
	}); err != nil {
		t.Fatalf("expected the re-enabled app to accept the subscription: %v", err)
	} else if len(scope.Channels) != 1 || scope.Channels[0] != instance.Channel {
		t.Errorf("expected the authorized channel %q, got %v", instance.Channel, scope.Channels)
	}
}

// TestRestoreKeepsUnreadableInstalledPath pins that a manifest which cannot be read
// at startup is not an uninstall: the path and the plugin's own enabled record stay
// in the state file, and a later start that can read the manifest restores the same
// plugin in the same state.
func TestRestoreKeepsUnreadableInstalledPath(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	missing := filepath.Join(t.TempDir(), "plugin.json")
	writeRegistryState(t, dataDir, StateFile{
		InstalledPaths:      []string{missing},
		PluginEnabledStates: map[string]bool{"ghost": false},
	})

	reg, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("New with an unreadable installed path: %v", err)
	}
	persisted := readRegistryState(t, dataDir)
	if len(persisted.InstalledPaths) != 1 || persisted.InstalledPaths[0] != missing {
		t.Fatalf("an unreadable installed path must be kept, got %v", persisted.InstalledPaths)
	}
	if enabled, ok := persisted.PluginEnabledStates["ghost"]; !ok || enabled {
		t.Errorf("the disabled record must survive an unreadable manifest, got %v (present=%v)", enabled, ok)
	}
	if err := reg.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Path recovery: the manifest is readable again on the next start.
	manifest := map[string]any{
		"id":               "ghost",
		"name":             "Ghost",
		"version":          "1.0.0",
		"protocol_version": 1,
		"apps": []any{map[string]any{
			"id":       "ghost_app",
			"name":     "Ghost App",
			"delivery": testDeliveryMap(),
			"schema": map[string]any{
				"$schema": Draft202012,
				"type":    "object",
				"properties": map[string]any{
					"type": map[string]any{"type": "string"},
					"data": map[string]any{"type": "object"},
				},
			},
		}},
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal recovered manifest: %v", err)
	}
	if err := os.WriteFile(missing, raw, 0o644); err != nil {
		t.Fatalf("write recovered manifest: %v", err)
	}

	recovered, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("reopen with the recovered manifest: %v", err)
	}
	defer recovered.Close()

	recovered.mu.RLock()
	host := recovered.hosts["ghost"]
	paths := append([]string(nil), recovered.installedPaths...)
	recovered.mu.RUnlock()
	if host == nil {
		t.Fatal("expected the recovered plugin to be restored")
	}
	if host.isEnabled() {
		t.Error("expected the carried disabled record to be applied")
	}
	if len(paths) != 1 || paths[0] != missing {
		t.Errorf("expected exactly the one installed path, got %v", paths)
	}
	compiled, ok := recovered.Compiled("ghost_app")
	if !ok {
		t.Fatal("expected the recovered plugin's app to be published")
	}
	if compiled.App.Enabled {
		t.Error("expected the recovered app to stay disabled with its plugin")
	}
	if info, ok := pluginInfoByID(recovered, "ghost"); !ok || info.Enabled {
		t.Errorf("expected the recovered plugin listed disabled, got %+v (present=%v)", info, ok)
	}
}

// TestRestoreRejectsHandshakeOnlyRuntimeClaim pins that the initialize handshake is
// what an execution target is finally validated against. A claimant that declares
// another plugin's runtime only in its handshake response must not become routable,
// and its refused claim must not be published as live.
func TestRestoreRejectsHandshakeOnlyRuntimeClaim(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	owner := declarativeRuntimeManifest(t, "runtime_owner", "owner_app", "shared_target")
	claimant := writeFixturePlugin(t, "aaa_claimant", "aaa_claimant_app", "shared_target", "", "")
	writeRegistryState(t, dataDir, StateFile{InstalledPaths: []string{owner, claimant}})

	reg, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	defer reg.Close()
	runtimes := wireRuntimeDirectory(t, reg, dataDir)

	spec, ok := runtimes.Runtime("shared_target")
	if !ok {
		t.Fatal("expected the accepted owner to keep the runtime resolvable")
	}
	if spec.PluginID != "runtime_owner" {
		t.Errorf("runtime claim resolved to %q instead of the accepted owner", spec.PluginID)
	}
	owners := 0
	for _, listed := range runtimes.Runtimes() {
		if listed.ID == "shared_target" {
			owners++
			if listed.PluginID != "runtime_owner" {
				t.Errorf("runtime listed under the rejected claimant %q", listed.PluginID)
			}
		}
	}
	if owners != 1 {
		t.Errorf("expected exactly one owner of the runtime id, got %d", owners)
	}

	info, ok := pluginInfoByID(reg, "aaa_claimant")
	if !ok {
		t.Fatal("a claimant whose final claims were refused must stay installed and listed")
	}
	if info.Enabled {
		t.Error("a claimant whose final claims were refused must not stay enabled")
	}
	if strings.TrimSpace(info.Error) == "" {
		t.Error("expected the refused claim to be reported on the claimant")
	}
	compiled, ok := reg.Compiled("aaa_claimant_app")
	if !ok {
		t.Fatal("expected the claimant's app entry to be retained for historical reads")
	}
	listed := false
	for _, app := range reg.Apps() {
		if app.ID == "aaa_claimant_app" {
			listed = true
			if app.Enabled {
				t.Error("the demoted claimant's App must not stay enabled in the directory")
			}
		}
	}
	if !listed {
		t.Error("expected the demoted claimant's App to stay readable through Apps()")
	}
	if compiled.App.Enabled {
		t.Error("a refused claimant must not stay published as live")
	}
}

// TestRejectedClaimReleasesRuntimeReservation pins both halves of the reservation
// rule: an accepted owner keeps its execution-target id even while disabled, and a
// claimant whose declaration was refused does not reserve it, so the legitimate
// owner can always be enabled again.
func TestRejectedClaimReleasesRuntimeReservation(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	owner := declarativeRuntimeManifest(t, "runtime_owner", "owner_app", "shared_target")
	claimant := writeFixturePlugin(t, "aaa_claimant", "aaa_claimant_app", "shared_target", "", "")
	writeRegistryState(t, dataDir, StateFile{
		InstalledPaths:      []string{owner, claimant},
		PluginEnabledStates: map[string]bool{"runtime_owner": false},
	})

	reg, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	defer reg.Close()
	runtimes := wireRuntimeDirectory(t, reg, dataDir)

	// The refused duplicate declared nothing in its manifest, so it was refused at
	// the ownership check and never started.
	if info, ok := pluginInfoByID(reg, "aaa_claimant"); !ok || info.Enabled || strings.TrimSpace(info.Error) == "" {
		t.Fatalf("expected a refused duplicate kept disabled with its error, got %+v (present=%v)", info, ok)
	}
	if _, ok := runtimes.Runtime("shared_target"); ok {
		t.Error("a disabled owner's runtime must not be resolvable")
	}

	// The refused claim must not hold the id against its legitimate owner.
	if err := reg.SetEnabled(ctx, "runtime_owner", true); err != nil {
		t.Fatalf("a refused claim must not block the legitimate owner: %v", err)
	}
	spec, ok := runtimes.Runtime("shared_target")
	if !ok {
		t.Fatal("expected the re-enabled owner's runtime to resolve")
	}
	if spec.PluginID != "runtime_owner" {
		t.Errorf("runtime claim resolved to %q instead of the legitimate owner", spec.PluginID)
	}

	// The refused claimant stays refused: enabling it cannot publish a claim the
	// gateway already rejected.
	if err := reg.SetEnabled(ctx, "aaa_claimant", true); err == nil {
		t.Error("a plugin whose declarations were refused must not become live")
	}
	if spec, ok := runtimes.Runtime("shared_target"); ok && spec.PluginID != "runtime_owner" {
		t.Errorf("runtime claim moved to %q after the refused claimant was toggled", spec.PluginID)
	}
}

// TestCloseDoesNotPublishRacingInstall pins that a Close which runs while a plugin
// is still completing its handshake is authoritative: the install must fail rather
// than publish a live child into a registry that is already shut down, and that
// child must be stopped instead of being left behind.
func TestCloseDoesNotPublishRacingInstall(t *testing.T) {
	ctx := context.Background()
	reg := newRegistry(t)
	gate := filepath.Join(t.TempDir(), "gate")
	pidFile := filepath.Join(t.TempDir(), "pid")
	path := writeFixturePlugin(t, "late_install", "late_install_app", "", gate, pidFile)

	installErr := make(chan error, 1)
	go func() { installErr <- reg.Install(ctx, path) }()

	// The child exists and is still held in its handshake, so the install cannot
	// have published yet.
	pid := waitForFixturePID(t, pidFile)
	if err := reg.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := os.WriteFile(gate, []byte("open"), 0o644); err != nil {
		t.Fatalf("open the fixture gate: %v", err)
	}

	if err := <-installErr; err == nil {
		t.Error("an install that raced Close must fail instead of publishing into a closed registry")
	}
	if _, ok := pluginInfoByID(reg, "late_install"); ok {
		t.Error("a closed registry must not list the racing plugin")
	}
	if _, ok := reg.Compiled("late_install_app"); ok {
		t.Error("a closed registry must not publish the racing plugin's app schema")
	}
	waitForProcessExit(t, pid)
}

// TestEnableDoesNotResurrectUninstalledPlugin pins that a removal which wins
// while an enable is starting its child is authoritative: the enable must fail
// and must never write back enabled App entries for a plugin the registry no
// longer holds. SetEnabled releases the catalog lock before it starts the child,
// so Uninstall commits while that child is still held in its handshake. The
// fixture's gate and announced pid park the enable in exactly that window,
// instead of racing the two mutations for the lock.
func TestEnableDoesNotResurrectUninstalledPlugin(t *testing.T) {
	ctx := context.Background()
	reg := newRegistry(t)
	gate := filepath.Join(t.TempDir(), "gate")
	pidFile := filepath.Join(t.TempDir(), "pid")
	// The first install completes its handshake, so the plugin is live before the
	// uninstall race starts.
	if err := os.WriteFile(gate, []byte("open"), 0o644); err != nil {
		t.Fatalf("open the fixture gate: %v", err)
	}
	path := writeFixturePlugin(t, "p_removed", "p_removed_app", "", gate, pidFile)
	if err := reg.Install(ctx, path); err != nil {
		t.Fatalf("install: %v", err)
	}
	firstPID := waitForFixturePID(t, pidFile)

	if err := reg.SetEnabled(ctx, "p_removed", false); err != nil {
		t.Fatalf("disable: %v", err)
	}
	waitForProcessExit(t, firstPID)
	// Both markers are cleared so the next child announces itself fresh and is
	// held before its handshake: the enable is parked inside Start.
	for _, marker := range []string{pidFile, gate} {
		if err := os.Remove(marker); err != nil {
			t.Fatalf("remove fixture marker %s: %v", marker, err)
		}
	}

	enableErr := make(chan error, 1)
	go func() { enableErr <- reg.SetEnabled(ctx, "p_removed", true) }()

	// The fresh PID marker proves the enable is mid-handshake: the previous
	// child has exited and its marker was removed before this start.
	racingPID := waitForFixturePID(t, pidFile)

	if err := reg.Uninstall(ctx, "p_removed"); err != nil {
		t.Fatalf("uninstall: %v", err)
	}
	// Release the held child: the teardown already closed its stdin, so it must
	// exit instead of outliving the plugin.
	if err := os.WriteFile(gate, []byte("open"), 0o644); err != nil {
		t.Fatalf("open the fixture gate: %v", err)
	}

	if err := <-enableErr; err == nil {
		t.Error("enabling a plugin that was uninstalled while it started must fail")
	}
	if _, ok := pluginInfoByID(reg, "p_removed"); ok {
		t.Error("an uninstalled plugin must not return to the listing")
	}
	reg.mu.RLock()
	_, present := reg.hosts["p_removed"]
	reg.mu.RUnlock()
	if present {
		t.Error("an uninstalled plugin must not return to the catalog")
	}
	compiled, ok := reg.Compiled("p_removed_app")
	if !ok {
		t.Fatal("uninstall must retain the app schema for historical reads")
	}
	if compiled.App.Enabled {
		t.Error("a racing enable must not re-enable the App entries of an uninstalled plugin")
	}
	waitForProcessExit(t, racingPID)
}

// TestRestoreStopsChildWhenHandshakeDeclarationsAreRejected pins two facts of a
// failed restore: the plugin stays listed with its error and disabled, and the
// child that already started is released instead of being orphaned.
func TestRestoreStopsChildWhenHandshakeDeclarationsAreRejected(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "restore-reject.pid")
	// A handshake schema without $schema is rejected by the catalog compiler.
	const invalidApps = `[{"id":"bad_decl_app","name":"bad_decl_app","delivery":{"modes":["in-session"],"default_mode":"in-session"},"schema":{"type":"object"}}]`
	path := writeFixturePluginWithApps(t, "bad_decl", "bad_decl_app", invalidApps, pidFile)
	writeRegistryState(t, dataDir, StateFile{InstalledPaths: []string{path}})

	reg, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	defer reg.Close()

	pid := waitForFixturePID(t, pidFile)
	info, ok := pluginInfoByID(reg, "bad_decl")
	if !ok {
		t.Fatal("a plugin rejected at restore must stay installed and listed")
	}
	if info.Enabled {
		t.Error("a plugin whose declarations were rejected must be disabled")
	}
	if strings.TrimSpace(info.Error) == "" {
		t.Error("expected the rejection to be reported on the plugin")
	}
	waitForProcessExit(t, pid)
}
