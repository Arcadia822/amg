package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

const larkTestSecret = "super-secret-value"

type vaultPut struct {
	Name  string
	Value string
	Rev   uint64
}

type vaultDelete struct {
	Name string
	Rev  uint64
}

// larkTestGateway is the management surface setup uses: plugin registry and the
// lark vault. It is deliberately strict about rev compare-and-set so the test
// fails if setup writes with a stale revision.
type larkTestGateway struct {
	mu        sync.Mutex
	decls     map[string]model.VaultDeclaration
	plugins   map[string]model.PluginInfo
	puts      []vaultPut
	deletes   []vaultDelete
	installs  int
	failPut   map[string]bool
	startFail bool
}

func newLarkTestGateway(t *testing.T) (*larkTestGateway, *httptest.Server) {
	t.Helper()
	gateway := &larkTestGateway{
		decls: map[string]model.VaultDeclaration{
			"app_id":        {App: "lark", Name: "app_id", Kind: "setting"},
			"app_secret":    {App: "lark", Name: "app_secret", Kind: "credential", Required: true},
			"bot_open_id":   {App: "lark", Name: "bot_open_id", Kind: "setting"},
			"owner_open_id": {App: "lark", Name: "owner_open_id", Kind: "setting"},
		},
		plugins: map[string]model.PluginInfo{},
		failPut: map[string]bool{},
	}
	server := httptest.NewServer(http.HandlerFunc(gateway.serve))
	t.Cleanup(server.Close)
	return gateway, server
}

func (g *larkTestGateway) install(pluginPath string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	info := model.PluginInfo{ID: "lark", Name: "Feishu Channel", Version: "1.0.0", Enabled: false}
	if g.startFail {
		info.Error = "missing required credential lark/app_secret"
	}
	g.plugins["lark"] = info
}

func (g *larkTestGateway) serve(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/plugins":
		list := make([]model.PluginInfo, 0, len(g.plugins))
		for _, plugin := range g.plugins {
			list = append(list, plugin)
		}
		writeJSON(w, list)
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/plugins":
		var body struct {
			Path string `json:"path"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		g.installs++
		installed := model.PluginInfo{ID: "lark", Name: "Feishu Channel", Version: "1.0.0", Enabled: false}
		if g.startFail {
			installed.Error = "missing required credential lark/app_secret"
		}
		g.plugins["lark"] = installed
		if g.startFail {
			http.Error(w, `plugin "lark" installed, but its process did not start: missing required credential lark/app_secret`, http.StatusBadRequest)
			return
		}
		writeJSON(w, map[string]any{"ok": true})
	case r.Method == http.MethodPut && r.URL.Path == "/api/v1/plugins/lark/enabled":
		var body struct {
			Enabled bool `json:"enabled"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		plugin := g.plugins["lark"]
		plugin.Enabled = body.Enabled
		g.plugins["lark"] = plugin
		writeJSON(w, map[string]any{"ok": true})
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/apps/lark/vault":
		list := make([]model.VaultDeclaration, 0, len(g.decls))
		for _, declaration := range g.decls {
			list = append(list, declaration)
		}
		writeJSON(w, list)
	case strings.HasPrefix(r.URL.Path, "/api/v1/apps/lark/vault/"):
		name := path.Base(r.URL.Path)
		declaration, known := g.decls[name]
		if !known {
			http.Error(w, fmt.Sprintf("unknown vault name %q", name), http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			var body struct {
				Value string `json:"value"`
				Rev   uint64 `json:"rev"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if g.failPut[name] {
				http.Error(w, "vault write failed", http.StatusInternalServerError)
				return
			}
			if declaration.Rev != body.Rev {
				http.Error(w, fmt.Sprintf("revision conflict: stored %d, expected %d", declaration.Rev, body.Rev), http.StatusConflict)
				return
			}
			g.puts = append(g.puts, vaultPut{Name: name, Value: body.Value, Rev: body.Rev})
			declaration.Present = true
			declaration.Rev++
			g.decls[name] = declaration
			writeJSON(w, declaration)
		case http.MethodDelete:
			var body struct {
				Rev uint64 `json:"rev"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if declaration.Rev != body.Rev {
				http.Error(w, "revision conflict", http.StatusConflict)
				return
			}
			g.deletes = append(g.deletes, vaultDelete{Name: name, Rev: body.Rev})
			g.decls[name] = model.VaultDeclaration{App: "lark", Name: name, Kind: declaration.Kind, TombstoneRev: body.Rev}
			writeJSON(w, map[string]any{"app": "lark", "name": name, "rev": body.Rev})
		default:
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	default:
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
	}
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

// fakeFeishu serves the registration device flow, the tenant token exchange and
// the bot identity endpoint on one host.
type fakeFeishu struct {
	mu         sync.Mutex
	beginCalls int
	pollCalls  int
	botCalls   int
	botBody    string
}

func newFakeFeishu(t *testing.T) (*fakeFeishu, *httptest.Server) {
	t.Helper()
	feishu := &fakeFeishu{botBody: `{"code":0,"bot":{"open_id":"ou_bot"}}`}
	server := httptest.NewServer(http.HandlerFunc(feishu.serve))
	t.Cleanup(server.Close)
	return feishu, server
}

func (f *fakeFeishu) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch r.URL.Path {
	case "/oauth/v1/app/registration":
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch r.PostForm.Get("action") {
		case "begin":
			f.beginCalls++
			writeJSON(w, map[string]any{
				"device_code":               "device-code-1",
				"user_code":                 "USER-CODE",
				"verification_uri":          "https://accounts.example/verify",
				"verification_uri_complete": "https://accounts.example/verify?code=USER-CODE",
				"interval":                  1,
				"expires_in":                600,
			})
		case "poll":
			f.pollCalls++
			writeJSON(w, map[string]any{
				"client_id":     "cli_test",
				"client_secret": larkTestSecret,
				"user_info":     map[string]any{"open_id": "ou_scan", "tenant_brand": "feishu"},
			})
		default:
			http.Error(w, "unexpected registration action", http.StatusBadRequest)
		}
	case "/open-apis/auth/v3/tenant_access_token/internal":
		writeJSON(w, map[string]any{"code": 0, "tenant_access_token": "tenant-token", "expire": 7200})
	case "/open-apis/bot/v3/info":
		f.botCalls++
		_, _ = io.WriteString(w, f.botBody)
	default:
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
	}
}

func larkSetupArgs(gatewayURL, feishuURL, pluginPath string, extra ...string) []string {
	args := []string{"setup", "--url", gatewayURL, "--accounts-url", feishuURL, "--openapi-url", feishuURL, "--plugin-path", pluginPath}
	return append(args, extra...)
}

func TestLarkSetupRefusesAnExistingAppWithoutReplace(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	gateway.decls["app_id"] = model.VaultDeclaration{App: "lark", Name: "app_id", Kind: "setting", Present: true, Rev: 2}
	feishu, feishuServer := newFakeFeishu(t)

	err := runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json"))
	if err == nil {
		t.Fatal("setup accepted an existing lark/app_id without --replace")
	}
	if !strings.Contains(err.Error(), "--replace") {
		t.Fatalf("error does not name the escape hatch: %v", err)
	}
	if feishu.beginCalls != 0 {
		t.Fatalf("setup started a registration before refusing: begin calls = %d", feishu.beginCalls)
	}
	if len(gateway.puts) != 0 {
		t.Fatalf("setup wrote vault values while refusing: %+v", gateway.puts)
	}
}

func TestLarkSetupStoresCompleteCredentialsWithoutPrintingTheSecret(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	feishu, feishuServer := newFakeFeishu(t)

	var runErr error
	out := captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json", "--owner-open-id", "ou_owner"))
	})
	if runErr != nil {
		t.Fatalf("setup: %v", runErr)
	}
	if strings.Contains(out, larkTestSecret) {
		t.Fatalf("stdout leaked the app secret: %s", out)
	}

	var result larkSetupOutput
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("decode JSON output: %v\n%s", err, out)
	}
	if result.Status != "configured" || result.AppID != "cli_test" || result.BotOpenID != "ou_bot" || result.OwnerOpenID != "ou_owner" {
		t.Fatalf("result = %+v", result)
	}
	if result.Plugin == nil || !result.Plugin.Installed || !result.Plugin.Enabled {
		t.Fatalf("plugin state = %+v", result.Plugin)
	}
	if len(result.NextSteps) != 3 {
		t.Fatalf("next steps = %v", result.NextSteps)
	}

	want := map[string]string{
		"app_secret":    larkTestSecret,
		"app_id":        "cli_test",
		"bot_open_id":   "ou_bot",
		"owner_open_id": "ou_owner",
	}
	if len(gateway.puts) != len(want) {
		t.Fatalf("vault writes = %+v", gateway.puts)
	}
	for _, put := range gateway.puts {
		if want[put.Name] != put.Value {
			t.Errorf("vault %s = %q, want %q", put.Name, put.Value, want[put.Name])
		}
	}
	if !gateway.plugins["lark"].Enabled {
		t.Fatal("setup did not enable the lark plugin")
	}
	if feishu.botCalls != 1 {
		t.Fatalf("bot identity calls = %d, want 1", feishu.botCalls)
	}
}

func TestLarkSetupWritesNothingWhenCredentialsAreRejected(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	feishu, feishuServer := newFakeFeishu(t)
	feishu.botBody = `{"code":99991663,"msg":"tenant access token invalid"}`

	var err error
	out := captureStdout(t, func() {
		err = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json"))
	})
	if err == nil {
		t.Fatal("setup accepted credentials the platform rejected")
	}
	if !strings.Contains(err.Error(), "cli_test") || !strings.Contains(err.Error(), "nothing was written") {
		t.Fatalf("error is not actionable: %v", err)
	}
	if strings.Contains(err.Error(), larkTestSecret) {
		t.Fatalf("error leaked the app secret: %v", err)
	}
	if len(gateway.puts) != 0 {
		t.Fatalf("setup stored a half credential set: %+v", gateway.puts)
	}
	if gateway.plugins["lark"].Enabled {
		t.Fatal("setup enabled the plugin after a failed credential check")
	}
	if out != "" {
		t.Fatalf("failed setup printed a result: %s", out)
	}
}

func TestLarkSetupNoWaitPrintsCopyableContinuation(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	feishu, feishuServer := newFakeFeishu(t)

	var runErr error
	out := captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--no-wait"))
	})
	if runErr != nil {
		t.Fatalf("setup --no-wait: %v", runErr)
	}
	for _, want := range []string{"https://accounts.example/verify?code=USER-CODE", "USER-CODE", "device-code-1", "--device-code"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output does not contain %q:\n%s", want, out)
		}
	}
	if feishu.pollCalls != 0 {
		t.Fatalf("--no-wait polled %d times", feishu.pollCalls)
	}
	if len(gateway.puts) != 0 {
		t.Fatalf("--no-wait wrote vault values: %+v", gateway.puts)
	}

	var result larkSetupOutput
	out = captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--no-wait", "--json"))
	})
	if runErr != nil {
		t.Fatalf("setup --no-wait --json: %v", runErr)
	}
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("decode JSON: %v\n%s", err, out)
	}
	if result.Status != "pending" || result.DeviceCode != "device-code-1" || result.UserCode != "USER-CODE" || result.ExpiresIn != 600 {
		t.Fatalf("pending result = %+v", result)
	}
}

func TestLarkSetupNoWaitDoesNotInstallThePlugin(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	_, feishuServer := newFakeFeishu(t)

	var runErr error
	out := captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--no-wait"))
	})
	if runErr != nil {
		t.Fatalf("setup --no-wait: %v", runErr)
	}
	if gateway.installs != 0 {
		t.Fatalf("--no-wait installed the plugin %d times; it must stay side-effect free", gateway.installs)
	}
	if !strings.Contains(out, "accounts.example/verify") {
		t.Fatalf("output does not contain the link:\n%s", out)
	}
}

func TestLarkSetupInstallsPluginWhenItsProcessCannotStartYet(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.startFail = true
	_, feishuServer := newFakeFeishu(t)

	var runErr error
	out := captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json"))
	})
	if runErr != nil {
		t.Fatalf("setup: %v", runErr)
	}
	var result larkSetupOutput
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("decode JSON: %v\n%s", err, out)
	}
	if gateway.installs != 1 {
		t.Fatalf("installs = %d", gateway.installs)
	}
	if result.Plugin == nil || !result.Plugin.Installed || !result.Plugin.Enabled {
		t.Fatalf("plugin state = %+v", result.Plugin)
	}
	if !strings.Contains(result.Plugin.Note, "credentials") {
		t.Fatalf("plugin note does not explain the start failure: %q", result.Plugin.Note)
	}
	if len(gateway.puts) != 3 {
		t.Fatalf("vault writes = %+v", gateway.puts)
	}
}

func TestLarkSetupReplaceOverwritesWithCurrentRevisions(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	gateway.decls["app_id"] = model.VaultDeclaration{App: "lark", Name: "app_id", Kind: "setting", Present: true, Rev: 3}
	gateway.decls["app_secret"] = model.VaultDeclaration{App: "lark", Name: "app_secret", Kind: "credential", Present: true, Rev: 4}
	_, feishuServer := newFakeFeishu(t)

	var runErr error
	captureStdout(t, func() {
		runErr = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--replace", "--json"))
	})
	if runErr != nil {
		t.Fatalf("setup --replace: %v", runErr)
	}
	revs := map[string]uint64{}
	for _, put := range gateway.puts {
		revs[put.Name] = put.Rev
	}
	if revs["app_id"] != 3 || revs["app_secret"] != 4 {
		t.Fatalf("replace ignored the stored revisions: %+v", gateway.puts)
	}
}

func TestLarkSetupRollsBackTheSecretWhenTheAppIDWriteFails(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	gateway.failPut["app_id"] = true
	_, feishuServer := newFakeFeishu(t)

	var err error
	captureStdout(t, func() {
		err = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json"))
	})
	if err == nil {
		t.Fatal("setup succeeded although lark/app_id was rejected")
	}
	if strings.Contains(err.Error(), larkTestSecret) {
		t.Fatalf("error leaked the app secret: %v", err)
	}
	if len(gateway.deletes) != 1 || gateway.deletes[0].Name != "app_secret" {
		t.Fatalf("rollback calls = %+v, want one lark/app_secret revoke", gateway.deletes)
	}
	if gateway.decls["app_secret"].Present {
		t.Fatal("the rollback left app_secret present")
	}
}

func TestLarkSetupKeepsThePairWhenBotIdentityCannotBeStored(t *testing.T) {
	gateway, gatewayServer := newLarkTestGateway(t)
	gateway.install("examples/plugins/channels/lark")
	gateway.failPut["bot_open_id"] = true
	_, feishuServer := newFakeFeishu(t)

	var err error
	captureStdout(t, func() {
		err = runLark(larkSetupArgs(gatewayServer.URL, feishuServer.URL, t.TempDir(), "--json"))
	})
	if err == nil {
		t.Fatal("setup succeeded although lark/bot_open_id was rejected")
	}
	if !strings.Contains(err.Error(), "already written: app_secret, app_id") || !strings.Contains(err.Error(), "ou_bot") {
		t.Fatalf("error does not explain the partial result: %v", err)
	}
	if len(gateway.puts) != 2 {
		t.Fatalf("credential writes = %+v, want the complete pair", gateway.puts)
	}
	if len(gateway.deletes) != 0 {
		t.Fatalf("setup rolled back a working credential pair: %+v", gateway.deletes)
	}
	if strings.Contains(err.Error(), larkTestSecret) {
		t.Fatalf("error leaked the app secret: %v", err)
	}
}
