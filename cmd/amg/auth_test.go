package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/host"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

type testStubRuntime struct{}

func (testStubRuntime) DeclaredRuntimes() []model.RuntimeSpec { return nil }
func (testStubRuntime) CachedRuntimeStatus(spec model.RuntimeSpec) model.RuntimeSpec {
	return spec
}
func (testStubRuntime) RuntimeStatus(_ context.Context, spec model.RuntimeSpec) model.RuntimeSpec {
	return spec
}
func (testStubRuntime) CreateRuntimeSession(_ context.Context, _ model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{SessionRef: "sess_e2e"}, nil
}
func (testStubRuntime) RuntimeRequestStatus(_ context.Context, _ model.RuntimeSpec, _ string) (model.RuntimeCreateResult, error) {
	return model.RuntimeCreateResult{SessionRef: "sess_e2e"}, nil
}

func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	orig := os.Stderr
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = w
	var out bytes.Buffer
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(&out, r)
		close(done)
	}()
	defer func() {
		os.Stderr = orig
	}()
	fn()
	_ = w.Close()
	<-done
	_ = r.Close()
	return out.String()
}

func TestRunDeviceFlowLoginHandlesSlowDownAndErrors(t *testing.T) {
	t.Run("slow_down increases interval and succeeds without leaking secret", func(t *testing.T) {
		var polls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/v1/auth/device/code":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"device_code":               "secret_device_code_xyz",
					"user_code":                 "BCDF-GHJK",
					"verification_uri":          "http://hub/auth/device",
					"verification_uri_complete": "http://hub/auth/device?user_code=BCDF-GHJK",
					"expires_in":                60,
					"interval":                  1,
				})
			case "/api/v1/auth/device/token":
				switch polls.Add(1) {
				case 1:
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": "authorization_pending"})
				case 2:
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": "slow_down", "interval": 1})
				default:
					_ = json.NewEncoder(w).Encode(map[string]any{
						"access_token": "amg_tok_super_secret_value",
						"token_type":   "Bearer",
						"token_id":     "dev-test",
						"device_name":  "laptop",
						"scope":        "client",
					})
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		tokPath := filepath.Join(t.TempDir(), "tokens", "hub.token")
		var stderrBuf bytes.Buffer
		res, err := runDeviceFlowLogin(context.Background(), srv.URL, "laptop", tokPath, &stderrBuf)
		if err != nil {
			t.Fatalf("runDeviceFlowLogin failed: %v", err)
		}
		if res.TokenID != "dev-test" || res.TokenFile != tokPath {
			t.Fatalf("unexpected result: %+v", res)
		}
		stderrText := stderrBuf.String()
		if !strings.Contains(stderrText, "BCDF-GHJK") || !strings.Contains(stderrText, "amg auth approve BCDF-GHJK") {
			t.Fatalf("stderr missing user code or approve hint:\n%s", stderrText)
		}
		if strings.Contains(stderrText, "secret_device_code_xyz") || strings.Contains(stderrText, "amg_tok_super_secret_value") {
			t.Fatalf("stderr leaked raw secret:\n%s", stderrText)
		}
		info, err := os.Stat(tokPath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("token file perm = %04o, want 0600", info.Mode().Perm())
		}
		raw, _ := os.ReadFile(tokPath)
		if strings.TrimSpace(string(raw)) != "amg_tok_super_secret_value" {
			t.Errorf("saved token mismatch: %q", string(raw))
		}
	})

	for _, tc := range []struct {
		name    string
		rfcErr  string
		wantMsg string
	}{
		{"access_denied", "access_denied", "denied"},
		{"expired_token", "expired_token", "expired"},
		{"invalid_grant", "invalid_grant", "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/auth/device/code":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"device_code": "dc",
						"user_code":   "BCDF-GHJK",
						"expires_in":  60,
						"interval":    1,
					})
				case "/api/v1/auth/device/token":
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": tc.rfcErr})
				}
			}))
			defer srv.Close()

			_, err := runDeviceFlowLogin(context.Background(), srv.URL, "laptop", filepath.Join(t.TempDir(), "t.token"), io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("expected error containing %q, got %v", tc.wantMsg, err)
			}
		})
	}

	t.Run("context cancellation stops polling", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_code": "dc",
				"user_code":   "BCDF-GHJK",
				"expires_in":  60,
				"interval":    5,
			})
		}))
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err := runDeviceFlowLogin(ctx, srv.URL, "laptop", filepath.Join(t.TempDir(), "t.token"), io.Discard)
		if err == nil || err != context.DeadlineExceeded {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
	})
}

func TestResolveRunnerTokenPrecedence(t *testing.T) {
	dir := t.TempDir()
	bindingPath := filepath.Join(dir, "client.json")
	flagTok := filepath.Join(dir, "flag.token")
	cfgTok := filepath.Join(dir, "cfg.token")
	clientTok := filepath.Join(dir, "client.token")

	for name, content := range map[string]string{
		flagTok:   "tok-flag\n",
		cfgTok:    "tok-cfg\n",
		clientTok: "tok-client\n",
	} {
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("AMG_CLIENT_CONFIG", bindingPath)
	t.Setenv("AMG_TOKEN_FILE", "")
	if err := clientconfig.Save(bindingPath, &clientconfig.Config{
		Schema:     clientconfig.Schema,
		GatewayURL: "http://hub.local:17890",
		TokenFile:  clientTok,
		Gateway:    clientconfig.Gateway{Name: "amg", AuthMode: model.AuthModeDeviceOAuth},
	}); err != nil {
		t.Fatal(err)
	}

	got, err := resolveRunnerToken(flagTok, cfgTok, filepath.Join(dir, "host.json"), "http://hub.local:17890")
	if err != nil || got != "tok-flag" {
		t.Fatalf("flag precedence = %q, %v; want tok-flag", got, err)
	}
	got, err = resolveRunnerToken("", cfgTok, filepath.Join(dir, "host.json"), "http://hub.local:17890")
	if err != nil || got != "tok-cfg" {
		t.Fatalf("cfg precedence = %q, %v; want tok-cfg", got, err)
	}
	got, err = resolveRunnerToken("", "", filepath.Join(dir, "host.json"), "http://hub.local:17890")
	if err != nil || got != "tok-client" {
		t.Fatalf("inherited client binding = %q, %v; want tok-client", got, err)
	}
	got, err = resolveRunnerToken("", "", filepath.Join(dir, "host.json"), "http://other.local:17890")
	if err != nil || got != "" {
		t.Fatalf("foreign hub must not inherit token = %q, %v", got, err)
	}
}

func TestDeviceOAuthEndToEndWithRealAPIServer(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	clientCfgPath := filepath.Join(t.TempDir(), "client.json")
	t.Setenv("AMG_CLIENT_CONFIG", clientCfgPath)
	t.Setenv("AMG_TOKEN_FILE", "")

	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer runtimes.Close()

	registry, err := plugin.New(ctx, plugin.Options{
		DataDir:           dataDir,
		ReservedToolNames: api.BuiltinToolNames(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	registry.SetRuntimeOwner(runtimes)

	service, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Retention:       24 * time.Hour,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	registry.Activate(service)

	const staticAdminToken = "amg_static_admin_e2e_token"
	apiSrv, err := api.New(
		service,
		registry,
		api.WithMode("hub"),
		api.WithLoopback(false),
		api.WithHostDirectory(runtimes),
		api.WithAuthMode(model.AuthModeDeviceOAuth),
		api.WithStaticAuthToken(staticAdminToken),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Real Hub server reachable directly for loopback management (or static admin token).
	hubSrv := httptest.NewServer(apiSrv.Handler())
	defer hubSrv.Close()

	// Reverse proxy simulating a remote client (adds X-Forwarded-For so
	// isLoopbackManagement returns false and device_oauth bearer auth is enforced).
	target, err := url.Parse(hubSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.Header.Set("X-Forwarded-For", "100.64.0.42")
	}
	remoteSrv := httptest.NewServer(proxy)
	defer remoteSrv.Close()

	// 1. Concurrent `amg connect <remoteURL>` runs in the main goroutine (so only
	// one goroutine captures os.Stdout/os.Stderr) while the operator goroutine
	// polls loopback management HTTP for the pending code and approves it with
	// requested slug "mac-dev".
	approveErrCh := make(chan error, 1)
	go func() {
		var userCode string
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			resp, gerr := http.Get(hubSrv.URL + "/api/v1/auth/device/pending")
			if gerr == nil {
				var pendingResp struct {
					Codes []model.OAuthDeviceCode `json:"codes"`
				}
				_ = json.NewDecoder(resp.Body).Decode(&pendingResp)
				_ = resp.Body.Close()
				if len(pendingResp.Codes) > 0 {
					userCode = pendingResp.Codes[0].UserCode
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		if userCode == "" {
			approveErrCh <- context.DeadlineExceeded
			return
		}
		payload, _ := json.Marshal(map[string]string{
			"user_code": userCode,
			"token_id":  "mac-dev",
		})
		resp, perr := http.Post(hubSrv.URL+"/api/v1/auth/device/approve", "application/json", bytes.NewReader(payload))
		if perr != nil {
			approveErrCh <- perr
			return
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			approveErrCh <- formatCLIHTTPError(resp.StatusCode, body)
			return
		}
		var approved model.OAuthDeviceCode
		if uerr := json.Unmarshal(body, &approved); uerr != nil {
			approveErrCh <- uerr
			return
		}
		if approved.RequestedTokenID != "mac-dev" {
			approveErrCh <- io.ErrUnexpectedEOF
			return
		}
		approveErrCh <- nil
	}()

	var connectErr error
	var connectOut string
	stderrText := captureStderr(t, func() {
		connectOut = captureStdout(t, func() {
			connectErr = run([]string{"connect", remoteSrv.URL, "--json"})
		})
	})
	if aerr := <-approveErrCh; aerr != nil {
		t.Fatalf("concurrent approval failed: %v\nstderr:\n%s", aerr, stderrText)
	}
	if connectErr != nil {
		t.Fatalf("amg connect failed: %v\nstderr:\n%s", connectErr, stderrText)
	}

	// Also exercise `amg auth pending`, `amg auth approve`, and `amg auth deny` CLI subcommands directly.
	codeResp, err := http.Post(remoteSrv.URL+"/api/v1/auth/device/code", "application/json", bytes.NewReader([]byte(`{"device_name":"tablet"}`)))
	if err != nil {
		t.Fatal(err)
	}
	var issued struct {
		UserCode string `json:"user_code"`
	}
	_ = json.NewDecoder(codeResp.Body).Decode(&issued)
	_ = codeResp.Body.Close()
	if issued.UserCode == "" {
		t.Fatal("failed to create secondary device code for CLI subcommand check")
	}
	pendingOut := captureStdout(t, func() {
		if perr := run([]string{"auth", "pending", "--url", hubSrv.URL, "--json"}); perr != nil {
			t.Fatalf("auth pending failed: %v", perr)
		}
	})
	if !strings.Contains(pendingOut, issued.UserCode) {
		t.Fatalf("auth pending missing user_code %s:\n%s", issued.UserCode, pendingOut)
	}
	denyOut := captureStdout(t, func() {
		if derr := run([]string{"auth", "deny", issued.UserCode, "--url", hubSrv.URL, "--json"}); derr != nil {
			t.Fatalf("auth deny failed: %v", derr)
		}
	})
	if !strings.Contains(denyOut, "denied") {
		t.Fatalf("auth deny unexpected output:\n%s", denyOut)
	}

	// Exercise `amg auth approve <user_code> --id slug` CLI subcommand directly.
	codeResp2, err := http.Post(remoteSrv.URL+"/api/v1/auth/device/code", "application/json", bytes.NewReader([]byte(`{"device_name":"cli-check"}`)))
	if err != nil {
		t.Fatal(err)
	}
	var issued2 struct {
		UserCode string `json:"user_code"`
	}
	_ = json.NewDecoder(codeResp2.Body).Decode(&issued2)
	_ = codeResp2.Body.Close()
	approveOut := captureStdout(t, func() {
		if aerr := run([]string{"auth", "approve", issued2.UserCode, "--id", "cli-approved", "--url", hubSrv.URL, "--json"}); aerr != nil {
			t.Fatalf("auth approve failed: %v", aerr)
		}
	})
	var approved2 model.OAuthDeviceCode
	if err := json.Unmarshal([]byte(approveOut), &approved2); err != nil {
		t.Fatalf("decode approve output: %v\n%s", err, approveOut)
	}
	if approved2.RequestedTokenID != "cli-approved" {
		t.Fatalf("requested_token_id = %q, want cli-approved", approved2.RequestedTokenID)
	}

	var report ConnectBindingReport
	if err := json.Unmarshal([]byte(connectOut), &report); err != nil {
		t.Fatalf("invalid connect JSON report: %v\n%s", err, connectOut)
	}
	if report.Status != "connected" || report.Gateway.AuthMode != model.AuthModeDeviceOAuth {
		t.Fatalf("unexpected connect report: %+v", report)
	}
	if report.TokenFile == "" {
		t.Fatal("connect report missing token_file")
	}
	tokInfo, err := os.Stat(report.TokenFile)
	if err != nil {
		t.Fatal(err)
	}
	if tokInfo.Mode().Perm() != 0o600 {
		t.Errorf("saved token file mode = %04o, want 0600", tokInfo.Mode().Perm())
	}
	savedTokenRaw, err := os.ReadFile(report.TokenFile)
	if err != nil {
		t.Fatal(err)
	}
	savedToken := strings.TrimSpace(string(savedTokenRaw))
	if savedToken == "" {
		t.Fatal("saved token is empty")
	}
	if strings.Contains(connectOut, savedToken) || strings.Contains(stderrText, savedToken) {
		t.Fatal("raw access token leaked to stdout or stderr")
	}

	cfg, err := clientconfig.Load(clientCfgPath)
	if err != nil || cfg == nil {
		t.Fatalf("client.json not loadable: %v", err)
	}
	if cfg.Gateway.AuthMode != model.AuthModeDeviceOAuth || cfg.TokenFile != report.TokenFile {
		t.Fatalf("unexpected client.json: %+v", cfg)
	}

	// 2. Runner inherits the persisted token via clientconfig.ResolveTokenFor and authenticates
	// host.Client register/commands/results against the real Hub.
	inheritedToken, err := resolveRunnerToken("", "", "", remoteSrv.URL)
	if err != nil {
		t.Fatalf("resolveRunnerToken: %v", err)
	}
	if inheritedToken != savedToken {
		t.Fatalf("runner did not inherit persisted device token")
	}

	runnerClient, err := host.NewClient(host.ClientOptions{
		HubURL: remoteSrv.URL,
		HostID: "host_e2e_oauth",
		Token:  inheritedToken,
		Bindings: map[string]host.Binding{
			"rt-e2e": {
				Spec:    model.RuntimeSpec{ID: "rt-e2e", Name: "E2E"},
				Runtime: testStubRuntime{},
			},
		},
	})
	if err != nil {
		t.Fatalf("host.NewClient: %v", err)
	}
	readyCh := make(chan string, 1)
	runtimes.SetReadyHook(func(hostID string, _ []string) {
		select {
		case readyCh <- hostID:
		default:
		}
	})

	runCtx, cancelRun := context.WithTimeout(ctx, 5*time.Second)
	runnerDone := make(chan error, 1)
	go func() { runnerDone <- runnerClient.Run(runCtx) }()

	registered := false
	select {
	case hostID := <-readyCh:
		registered = hostID == "host_e2e_oauth"
	case <-time.After(3 * time.Second):
	}
	cancelRun()
	<-runnerDone
	if !registered {
		t.Fatal("host.Client with inherited Bearer token failed to connect and become ready on device_oauth Hub")
	}

	// 3. `amg auth tokens` lists mac-dev (works with static admin token too!).
	adminTokenFile := filepath.Join(t.TempDir(), "admin.token")
	if err := os.WriteFile(adminTokenFile, []byte(staticAdminToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tokensOut := captureStdout(t, func() {
		if terr := run([]string{"auth", "tokens", "--url", remoteSrv.URL, "--token-file", adminTokenFile, "--json"}); terr != nil {
			t.Fatalf("auth tokens with admin token failed: %v", terr)
		}
	})
	var tokensResp struct {
		Tokens []model.OAuthClientToken `json:"tokens"`
	}
	if err := json.Unmarshal([]byte(tokensOut), &tokensResp); err != nil {
		t.Fatalf("decode tokens: %v\n%s", err, tokensOut)
	}
	foundMacDev := false
	for _, tok := range tokensResp.Tokens {
		if tok.ID == "mac-dev" {
			foundMacDev = true
		}
	}
	if !foundMacDev {
		t.Fatalf("expected mac-dev token in list: %+v", tokensResp.Tokens)
	}

	// 4. `amg auth revoke mac-dev` revokes the token and blocks subsequent remote calls.
	captureStdout(t, func() {
		if rerr := run([]string{"auth", "revoke", "mac-dev", "--url", remoteSrv.URL, "--token-file", adminTokenFile, "--json"}); rerr != nil {
			t.Fatalf("auth revoke failed: %v", rerr)
		}
	})
	req, _ := http.NewRequest(http.MethodGet, remoteSrv.URL+"/api/v1/tool-schemas", nil)
	req.Header.Set("Authorization", "Bearer "+savedToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked token got HTTP %d, want 401", resp.StatusCode)
	}
	// Verify --all still shows the revoked token.
	allTokensOut := captureStdout(t, func() {
		if terr := run([]string{"auth", "tokens", "--all", "--url", hubSrv.URL, "--json"}); terr != nil {
			t.Fatalf("auth tokens --all failed: %v", terr)
		}
	})
	if !strings.Contains(allTokensOut, "mac-dev") || !strings.Contains(allTokensOut, "revoked_at") {
		t.Fatalf("expected revoked mac-dev in --all output:\n%s", allTokensOut)
	}
}

func TestServeMuxMountsAuthDeviceAndEnforcesStaticTokenFileMode(t *testing.T) {
	tempDir := t.TempDir()
	dataDir := filepath.Join(tempDir, "data")
	configFile := filepath.Join(tempDir, "amg.json")
	staticTokFile := filepath.Join(tempDir, "static.token")
	if err := os.WriteFile(staticTokFile, []byte("amg_static_test_tok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configFile, []byte(`{"auth_mode":"device_oauth","agents":[],"subscriptions":[],"plugins":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Non-0600 static token file must be rejected.
	if err := serveWithContext(context.Background(), []string{
		"--data-dir", dataDir,
		"--config", configFile,
		"--auth-static-token-file", staticTokFile,
		"--listen", "127.0.0.1:0",
	}); err == nil || !strings.Contains(err.Error(), "0600") {
		t.Fatalf("expected 0600 rejection for static token file, got %v", err)
	}

	if err := os.Chmod(staticTokFile, 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	webDir := filepath.Join("..", "..", "web")
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- serveWithContext(ctx, []string{
			"--data-dir", dataDir,
			"--config", configFile,
			"--web-dir", webDir,
			"--auth-static-token-file", staticTokFile,
			"--listen", addr,
		})
	}()
	defer func() {
		cancel()
		select {
		case <-serveErr:
		case <-time.After(5 * time.Second):
		}
	}()

	baseURL := "http://" + addr
	client := &http.Client{Timeout: 2 * time.Second}
	ready := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, gerr := client.Get(baseURL + "/api/v1/hello")
		if gerr == nil {
			var hello GatewayIdentity
			_ = json.NewDecoder(resp.Body).Decode(&hello)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && hello.AuthMode == model.AuthModeDeviceOAuth {
				ready = true
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("serve() did not start with auth_mode=device_oauth from config")
	}

	// Critical (#94): GET /auth/device MUST be served by API handler, NOT shadowed by web FileServer.
	resp, err := client.Get(baseURL + "/auth/device?user_code=BCDF-GHJK")
	if err != nil {
		t.Fatalf("GET /auth/device failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /auth/device status = %d, want 200; body=%s", resp.StatusCode, string(bodyBytes))
	}
	if !strings.Contains(string(bodyBytes), "Authorize AMG Device") {
		t.Fatalf("GET /auth/device did not serve device authorization page; got:\n%s", string(bodyBytes))
	}
	if resp.Header.Get("X-Frame-Options") != "DENY" {
		t.Errorf("X-Frame-Options = %q, want DENY", resp.Header.Get("X-Frame-Options"))
	}
}
