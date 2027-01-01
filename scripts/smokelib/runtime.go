package smokelib

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// ---------------------------------------------------------------------------
// registered plugin Runtime (the only new-session execution target)
//
// AMG never executes a harness. Every new-session launch names a Runtime that a
// plugin registered, and that Runtime creates its own session and reports the
// user-facing entry. These helpers install the provider through the real plugin
// route, read the live runtime directory over both transports, and name the
// exact prerequisite when no genuine Runtime exists. A gateway-local harness
// process is never used as a substitute, and nothing here is stubbed.
// ---------------------------------------------------------------------------

// runtimePrereqReason is recorded by every check that cannot run without a
// registered Runtime.
const runtimePrereqReason = "no registered Runtime is available for new-session launches"

// pluginManifest is the slice of a plugin manifest this program reads: the plugin
// id and the execution targets the plugin declares.
type pluginManifest struct {
	ID       string            `json:"id"`
	Env      map[string]string `json:"env,omitempty"`
	Runtimes []struct {
		ID        string   `json:"id"`
		Name      string   `json:"name"`
		Harnesses []string `json:"harnesses"`
	} `json:"runtimes"`
}

// runtimeRecord is one entry of GET /api/v1/runtimes and of amg_runtimes.
type runtimeRecord struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	PluginID        string   `json:"plugin_id"`
	Harnesses       []string `json:"harnesses"`
	Description     string   `json:"description"`
	Enabled         bool     `json:"enabled"`
	Online          bool     `json:"online"`
	LastHeartbeatAt string   `json:"last_heartbeat_at"`
	Error           string   `json:"error"`
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

func runtimeIDs(list []runtimeRecord) []string {
	ids := make([]string, 0, len(list))
	for _, record := range list {
		ids = append(ids, record.ID)
	}
	sort.Strings(ids)
	return ids
}

// onlineRuntimeIDs names the targets of one plugin that report online right now.
func onlineRuntimeIDs(list []runtimeRecord) []string {
	ids := make([]string, 0, len(list))
	for _, record := range list {
		if record.Online {
			ids = append(ids, record.ID)
		}
	}
	sort.Strings(ids)
	return ids
}

// nativeRuntimePrerequisite states the one operator-supplied fact a real native
// launch needs, or "" when a declared target already reports online. This program
// owns a native scope of its own so a run never adopts a user session, and it
// never starts a native server: a provider manifest - or the ambient environment -
// naming a live session is what makes the launch checks real.
func nativeRuntimePrerequisite(e *env, targets []runtimeRecord) string {
	if len(onlineRuntimeIDs(targets)) > 0 {
		return ""
	}
	lead := "the provider's own session variable"
	if names := providerSessionEnvNames(e.runtime.pluginDir); len(names) > 0 {
		lead = strings.Join(names, " / ")
	}
	return fmt.Sprintf("no declared Runtime target reports online and this run owns the generated native session %q (%s); "+
		"point the provider at a live session before running: supply %s through the provider's own manifest env block or the ambient environment, "+
		"or pass --runtime-plugin DIR whose manifest env block names one",
		e.runtime.session, e.runtime.sessionSource, lead)
}

// readPluginManifest reads <dir>/plugin.json. Discovery is contract-based: an
// enabled plugin declares its execution targets in its manifest and/or at
// initialize.
func readPluginManifest(dir string) (pluginManifest, error) {
	var manifest pluginManifest
	path := filepath.Join(dir, "plugin.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return manifest, fmt.Errorf("decode %s: %w", path, err)
	}
	return manifest, nil
}

// runtimeDeclaringPluginDirs lists the example plugin directories that declare a
// runtime id, in a stable order.
func runtimeDeclaringPluginDirs(repo string) []string {
	root := filepath.Join(repo, "examples", "plugins")
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	found := []string{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		manifest, err := readPluginManifest(dir)
		if err != nil {
			continue
		}
		for _, runtime := range manifest.Runtimes {
			if strings.TrimSpace(runtime.ID) != "" {
				found = append(found, dir)
				break
			}
		}
	}
	sort.Strings(found)
	return found
}

// preferredRuntimePluginDir resolves the plugin directory whose Runtime this run
// targets: the explicit --runtime-plugin path, else the example plugin that
// declares the wanted --runtime-id, else the first runtime-declaring example
// plugin in a stable order. No provider is privileged by name: the choice is the
// operator's flag, the wanted target id, or plain discovery.
func preferredRuntimePluginDir(repo, explicit, wantID string) string {
	if dir := strings.TrimSpace(explicit); dir != "" {
		return dir
	}
	candidates := runtimeDeclaringPluginDirs(repo)
	if len(candidates) == 0 {
		return ""
	}
	if want := strings.TrimSpace(wantID); want != "" {
		for _, candidate := range candidates {
			manifest, err := readPluginManifest(candidate)
			if err != nil {
				continue
			}
			for _, runtime := range manifest.Runtimes {
				if runtime.ID == want {
					return candidate
				}
			}
		}
	}
	return candidates[0]
}

// runtimeDirectory reads the live runtime directory over the HTTP route.
func (e *env) runtimeDirectory() ([]runtimeRecord, string, error) {
	status, body, err := e.getJSON("/api/v1/runtimes", nil)
	if err != nil {
		return nil, "", err
	}
	if status >= 300 {
		return nil, string(body), fmt.Errorf("runtimes route HTTP %d: %s", status, errorText(body))
	}
	var list []runtimeRecord
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, string(body), fmt.Errorf("decode runtimes: %w (%s)", err, string(body))
	}
	return list, string(body), nil
}

// runtimeDirectoryByTool reads the same directory through the amg_runtimes tool.
func (e *env) runtimeDirectoryByTool(session string) ([]runtimeRecord, error) {
	raw, err := e.tool(session, "amg_runtimes", nil)
	if err != nil {
		return nil, err
	}
	var list []runtimeRecord
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("decode amg_runtimes: %w (%s)", err, string(raw))
	}
	return list, nil
}

// resolveRuntimeHarness picks the harness the smoke scenario asks the Runtime to
// launch. The default is the --runtime-harness value; when the Runtime declares
// its harnesses, the choice stays inside that declaration instead of inventing one.
func resolveRuntimeHarness(want string, declared []string) (string, error) {
	if want == "" {
		want = "omp"
	}
	if len(declared) == 0 {
		return want, nil
	}
	if containsString(declared, want) {
		return want, nil
	}
	if len(declared) == 1 {
		return declared[0], nil
	}
	return "", fmt.Errorf("the Runtime declares harnesses %v, none of them %q; pass --runtime-harness with one of them",
		declared, want)
}

// selectRuntimeTarget resolves the one target this run drives out of the targets
// the installed plugin registered. An explicit want is authoritative and must
// exist; otherwise the run prefers the plugin's local target - an id that names
// the local machine, such as "local" or "tern-local" - and falls back to the
// first declared target. No target id is hardcoded to a provider.
func selectRuntimeTarget(targets []runtimeRecord, want string) (runtimeRecord, error) {
	if len(targets) == 0 {
		return runtimeRecord{}, errors.New("the plugin registered no runtime targets")
	}
	if want = strings.TrimSpace(want); want != "" {
		for _, target := range targets {
			if target.ID == want {
				return target, nil
			}
		}
		return runtimeRecord{}, fmt.Errorf("the plugin declared no target %q; it declares %v",
			want, runtimeIDs(targets))
	}
	for _, target := range targets {
		if isLocalRuntimeID(target.ID) {
			return target, nil
		}
	}
	return targets[0], nil
}

// isLocalRuntimeID reports whether a target id names the machine this run runs on.
// Providers name it "local" or prefix it with their own id, so the check is on the
// whole word rather than one provider's spelling.
func isLocalRuntimeID(id string) bool {
	value := strings.ToLower(strings.TrimSpace(id))
	return value == "local" || strings.HasSuffix(value, "-local") || strings.HasSuffix(value, "_local")
}

// checkRuntimeTarget resolves the registered plugin Runtime that every
// new-session launch in this run targets. The provider is installed through the
// real plugin route and discovered on the live gateway over both transports;
// when no genuine Runtime is available the check names the exact prerequisite,
// and every dependent check reports itself as not confirmed.
func (r *runner) checkRuntimeTarget(e *env) {
	const name = "runtime.registered_target"
	if !r.group(name) {
		return
	}
	candidates := []string{}
	if dir := strings.TrimSpace(e.runtime.pluginDir); dir != "" {
		candidates = append(candidates, dir)
	} else {
		candidates = runtimeDeclaringPluginDirs(e.repo)
	}
	dir := preferredRuntimePluginDir(e.repo, e.runtime.pluginDir, e.runtime.wantID)
	evidence := map[string]any{
		"flag":         e.runtime.pluginDir,
		"candidates":   candidates,
		"plugins_root": filepath.Join(e.repo, "examples", "plugins"),
	}
	if dir == "" {
		r.failPrereq(name,
			"no plugin that declares an execution target was found: AMG creates new-session sessions only through a Runtime registered by an enabled plugin, and no plugin under examples/plugins declares runtimes[]",
			"the Runtime provider owner must ship a plugin whose manifest declares runtimes[] (for example examples/plugins/<provider>/plugin.json with \"runtimes\":[{\"id\":\"rt_local\",\"harnesses\":[\"omp\"]}]), or pass --runtime-plugin DIR",
			evidence)
		return
	}
	evidence["plugin_dir"] = dir
	manifest, manifestErr := readPluginManifest(dir)
	if manifestErr != nil {
		r.failPrereq(name, "the candidate plugin manifest is unreadable: "+manifestErr.Error(),
			"the Runtime plugin directory must contain a readable plugin.json declaring runtimes[]", evidence)
		return
	}
	evidence["manifest"] = manifest
	if _, err := e.cli("plugin", "install", dir, "--url", e.gw.url); err != nil {
		r.failPrereq(name, "amg plugin install "+dir+" failed: "+err.Error(),
			"the Runtime plugin must start over the stdio JSON-RPC framework (its own toolchain must be present)", evidence)
		return
	}
	list, raw, listErr := e.runtimeDirectory()
	evidence["runtimes_route"] = raw
	evidence["runtimes_error"] = errText(listErr)
	if listErr != nil {
		r.fail(name, "the runtime directory could not be read: "+listErr.Error(), evidence)
		return
	}
	declared := []string{}
	for _, runtime := range manifest.Runtimes {
		declared = append(declared, runtime.ID)
	}
	targets := []runtimeRecord{}
	for _, record := range list {
		if record.PluginID != manifest.ID {
			continue
		}
		if len(declared) > 0 && !containsString(declared, record.ID) {
			continue
		}
		targets = append(targets, record)
	}
	evidence["installed_plugin_id"] = manifest.ID
	evidence["declared_runtime_ids"] = declared
	evidence["registered_for_plugin"] = len(targets)
	if len(targets) == 0 {
		r.fail(name, fmt.Sprintf("the installed plugin %q registered no execution targets in the runtime directory matching %v",
			manifest.ID, declared), evidence)
		return
	}
	target, targetErr := selectRuntimeTarget(targets, e.runtime.wantID)
	if targetErr != nil {
		r.failPrereq(name, targetErr.Error(),
			"pass --runtime-id with one of the target ids the selected plugin declares", evidence)
		return
	}
	harness, harnessErr := resolveRuntimeHarness(e.runtime.harness, target.Harnesses)
	if harnessErr != nil {
		r.fail(name, harnessErr.Error(), evidence)
		return
	}
	e.runtime.id = target.ID
	e.runtime.harness = harness
	e.runtime.declared = append([]string{}, target.Harnesses...)
	evidence["runtime"] = target
	evidence["harness"] = harness
	evidence["runtime_session"] = e.runtime.session
	evidence["runtime_session_source"] = e.runtime.sessionSource
	evidence["targets_online"] = onlineRuntimeIDs(targets)
	if note := nativeRuntimePrerequisite(e, targets); note != "" {
		evidence["native_prerequisite"] = note
	}
	r.pass(name, fmt.Sprintf("the plugin %q registered %d Runtime targets %v (declared %v) and this run targets %q with harness %q",
		manifest.ID, len(targets), runtimeIDs(targets), declared, target.ID, harness), evidence)

	// Both transports must publish the same directory.
	const toolCheck = "runtime.directory_matches_tool"
	probe := "smoke-sess-runtime-probe"
	if _, err := e.registerSession(probe, "Smoke runtime probe session"); err != nil {
		r.fail(toolCheck, "register the runtime probe session: "+err.Error(), evidence)
		return
	}
	toolList, toolErr := e.runtimeDirectoryByTool(probe)
	routeIDs, toolIDs := runtimeIDs(list), runtimeIDs(toolList)
	toolEvidence := map[string]any{
		"route_ids":  routeIDs,
		"tool_ids":   toolIDs,
		"tool_error": errText(toolErr),
		"runtime":    target.ID,
	}
	switch {
	case toolErr != nil:
		r.fail(toolCheck, "amg_runtimes failed: "+toolErr.Error(), toolEvidence)
	case !sameJSON(routeIDs, toolIDs):
		r.fail(toolCheck, fmt.Sprintf("GET /api/v1/runtimes %v and amg_runtimes %v disagree", routeIDs, toolIDs), toolEvidence)
	default:
		r.pass(toolCheck, fmt.Sprintf("both transports publish the same runtime directory %v", routeIDs), toolEvidence)
	}
}
