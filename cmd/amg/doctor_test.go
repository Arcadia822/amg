package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

func supportedProtocol() string {
	return strconv.Itoa(plugin.SupportedProtocolVersion)
}

// testGateway runs the real gateway HTTP surface over a temporary data directory,
// so doctor is exercised against the same read APIs a deployment exposes.
func testGateway(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	registry, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create plugin registry: %v", err)
	}
	t.Cleanup(func() { registry.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("failed to create the runtime directory: %v", err)
	}
	t.Cleanup(func() { runtimes.Close() })
	registry.SetRuntimeOwner(runtimes)
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         registry,
		AppAuthorizer:   registry,
		MessageComposer: registry,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("failed to create core service: %v", err)
	}
	t.Cleanup(func() { svc.Close() })
	server, err := api.New(svc, registry, api.WithHostDirectory(runtimes))
	if err != nil {
		t.Fatalf("failed to create api server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return ts, dataDir
}

func registerTestSession(t *testing.T, gatewayURL, id, kind, harness, workspace string) {
	t.Helper()
	method, path := http.MethodPost, "/api/v1/sessions"
	payload := any(map[string]string{
		"id": id, "kind": kind, "title": kind + " " + id, "harness": harness, "workspace": workspace,
	})
	if kind == "agent" {
		// The agent route takes only the settings it stores, and rejects unknown fields.
		method, path = http.MethodPut, "/api/v1/agents/"+id
		payload = map[string]any{"title": "agent " + id, "settings": map[string]string{"harness": harness, "workspace": workspace}}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to encode %s: %v", kind, err)
	}
	req, err := http.NewRequest(method, gatewayURL+path, strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("failed to build %s request: %v", kind, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to register %s: %v", kind, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register %s returned HTTP %d", kind, resp.StatusCode)
	}
}

func findCheck(t *testing.T, checks []DoctorCheck, id string) DoctorCheck {
	t.Helper()
	for _, check := range checks {
		if check.ID == id {
			return check
		}
	}
	t.Fatalf("doctor report has no %q check", id)
	return DoctorCheck{}
}

// closedPort returns a loopback URL where nothing listens.
func closedPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to reserve a port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

type fixtureResponse struct {
	status int
	body   string
	delay  time.Duration
}

func fixtureServer(t *testing.T, routes map[string]fixtureResponse) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp, ok := routes[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if resp.delay > 0 {
			time.Sleep(resp.delay)
		}
		if resp.status != 0 {
			w.WriteHeader(resp.status)
		}
		_, _ = w.Write([]byte(resp.body))
	}))
	t.Cleanup(ts.Close)
	return ts
}

func helloBody(t *testing.T, protocol, mode string) string {
	t.Helper()
	b, err := json.Marshal(api.HelloResponse{
		Name: "amg", Version: "test", Protocol: protocol, Mode: mode, TrustedNetwork: "loopback",
	})
	if err != nil {
		t.Fatalf("failed to encode hello: %v", err)
	}
	return string(b)
}

// fakeDetector is the read-only harness detector doctor accepts, so harness
// scenarios are deterministic instead of depending on the machine running tests.
type fakeDetector struct {
	binaries map[string]string
	paths    map[string]bool
	output   map[string]string
	home     string
}

func (f fakeDetector) LookPath(file string) (string, error) {
	if path, ok := f.binaries[file]; ok {
		return path, nil
	}
	return "", os.ErrNotExist
}

func (f fakeDetector) Stat(path string) (os.FileInfo, error) {
	if f.paths[path] {
		return fakeFileInfo{name: filepath.Base(path)}, nil
	}
	return nil, os.ErrNotExist
}

func (f fakeDetector) Command(ctx context.Context, name string, args ...string) ([]byte, error) {
	if out, ok := f.output[name]; ok {
		return []byte(out), nil
	}
	return nil, os.ErrNotExist
}

func (f fakeDetector) UserHomeDir() (string, error) {
	return f.home, nil
}

type fakeFileInfo struct{ name string }

func (f fakeFileInfo) Name() string       { return f.name }
func (f fakeFileInfo) Size() int64        { return 0 }
func (f fakeFileInfo) Mode() os.FileMode  { return 0 }
func (f fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (f fakeFileInfo) IsDir() bool        { return false }
func (f fakeFileInfo) Sys() any           { return nil }

func TestDoctorGatewayDownReportsUnreachableWithoutGuessing(t *testing.T) {
	url := closedPort(t)
	report, code := doctor(context.Background(), doctorOptions{URL: url, Timeout: time.Second})

	if code != doctorExitFail {
		t.Fatalf("exit code = %d, want %d when the gateway is down", code, doctorExitFail)
	}
	gateway := findCheck(t, report.Checks, "gateway")
	if gateway.Status != statusFail || gateway.Code != "gateway.unreachable" {
		t.Fatalf("gateway check = %s/%s, want fail/gateway.unreachable", gateway.Status, gateway.Code)
	}
	if gateway.Suggestion == "" {
		t.Error("gateway.unreachable must carry an executable suggestion")
	}
	if report.Gateway.Reachable {
		t.Error("gateway must not be reported reachable when nothing answered")
	}
	for _, id := range []string{"protocol", "mode"} {
		check := findCheck(t, report.Checks, id)
		if check.Status != statusUnknown {
			t.Errorf("%s check = %s, want unknown when hello could not be read", id, check.Status)
		}
	}
	runtime := findCheck(t, report.Checks, "runtime")
	if runtime.Status != statusUnknown {
		t.Errorf("runtime check = %s, want unknown (never not_configured) when the directory could not be read", runtime.Status)
	}
	triggers := findCheck(t, report.Checks, "triggers")
	if triggers.Code != "triggers.no_identity" {
		t.Errorf("triggers code = %s, want triggers.no_identity", triggers.Code)
	}
	if report.Summary.Fail != 1 {
		t.Errorf("summary fail = %d, want exactly the gateway check", report.Summary.Fail)
	}
}

func TestDoctorHealthyGatewayWithoutRuntimeIsNotConfigured(t *testing.T) {
	ts, dataDir := testGateway(t)
	report, code := doctor(context.Background(), doctorOptions{
		URL:     ts.URL,
		DataDir: dataDir,
		Timeout: 5 * time.Second,
	})
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 when nothing failed: %+v", code, report.Summary)
	}
	if check := findCheck(t, report.Checks, "gateway"); check.Status != statusOK {
		t.Errorf("gateway check = %s/%s, want ok", check.Status, check.Code)
	}
	if check := findCheck(t, report.Checks, "protocol"); check.Code != "gateway.protocol_ok" {
		t.Errorf("protocol check = %s, want gateway.protocol_ok", check.Code)
	}
	if check := findCheck(t, report.Checks, "mode"); check.Status != statusOK {
		t.Errorf("mode check = %s/%s, want ok for the default local mode", check.Status, check.Code)
	}
	runtime := findCheck(t, report.Checks, "runtime")
	if runtime.Status != statusNotConfigured || runtime.Code != "runtime.not_configured" {
		t.Errorf("runtime check = %s/%s, want not_configured/runtime.not_configured for an empty runtime directory", runtime.Status, runtime.Code)
	}
	storage := findCheck(t, report.Checks, "storage")
	if storage.Status != statusOK || storage.Code != "storage.ok" {
		t.Errorf("storage check = %s/%s, want ok/storage.ok", storage.Status, storage.Code)
	}
	facts, ok := storage.Facts.(storageFacts)
	if !ok || facts.Path != dataDir || facts.Bytes <= 0 || facts.Files <= 0 {
		t.Errorf("storage facts = %+v, want measured bytes and files for %s", storage.Facts, dataDir)
	}
	if report.Summary.Fail != 0 {
		t.Errorf("summary fail = %d, want 0", report.Summary.Fail)
	}
}

func TestDoctorGatewayBoundaryFailuresAreDistinct(t *testing.T) {
	cases := []struct {
		name   string
		route  fixtureResponse
		check  string
		status string
		code   string
		detail string
	}{
		{
			name:   "unknown protocol fixture",
			route:  fixtureResponse{body: helloBody(t, "99", "local")},
			check:  "protocol",
			status: statusFail,
			code:   "gateway.protocol_unsupported",
			detail: `"99"`,
		},
		{
			name:   "hello endpoint missing",
			route:  fixtureResponse{status: http.StatusNotFound, body: `{"error":"404 page not found"}`},
			check:  "gateway",
			status: statusFail,
			code:   "gateway.hello_missing",
			detail: "404",
		},
		{
			name:   "permission denied",
			route:  fixtureResponse{status: http.StatusForbidden, body: `{"error":"forbidden"}`},
			check:  "gateway",
			status: statusFail,
			code:   "gateway.permission",
			detail: "403",
		},
		{
			name:   "non AMG body",
			route:  fixtureResponse{body: "<html>not json</html>"},
			check:  "gateway",
			status: statusFail,
			code:   "gateway.invalid_response",
			detail: "not AMG hello JSON",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := fixtureServer(t, map[string]fixtureResponse{"/api/v1/hello": tc.route})
			report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 2 * time.Second})
			if code != doctorExitFail {
				t.Fatalf("exit code = %d, want %d", code, doctorExitFail)
			}
			check := findCheck(t, report.Checks, tc.check)
			if check.Status != tc.status || check.Code != tc.code {
				t.Fatalf("%s check = %s/%s, want %s/%s (%s)", tc.check, check.Status, check.Code, tc.status, tc.code, check.Detail)
			}
			if !strings.Contains(check.Detail, tc.detail) {
				t.Errorf("detail = %q, want it to contain %q", check.Detail, tc.detail)
			}
			// A fixture answers hello only: it must never be mistaken for a full
			// harness/runtime deployment.
			if runtime := findCheck(t, report.Checks, "runtime"); runtime.Status == statusOK {
				t.Errorf("runtime check = ok for a hello-only fixture: %s", runtime.Detail)
			}
			if harness := findCheck(t, report.Checks, "harness"); harness.Status == statusOK {
				t.Errorf("harness check = ok without any harness facts: %s", harness.Detail)
			}
		})
	}
}

func TestDoctorProtocolMismatchNamesBothVersions(t *testing.T) {
	ts := fixtureServer(t, map[string]fixtureResponse{"/api/v1/hello": {body: helloBody(t, "99", "local")}})
	report, _ := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 2 * time.Second})
	check := findCheck(t, report.Checks, "protocol")
	if !strings.Contains(check.Detail, "99") || !strings.Contains(check.Detail, supportedProtocol()) {
		t.Fatalf("detail = %q, want gateway protocol and the supported protocol", check.Detail)
	}
	if strings.Contains(strings.ToLower(check.Detail), "all versions") {
		t.Errorf("detail = %q, must compare against the supported protocol only", check.Detail)
	}
	if report.Gateway.SupportedProtocol != supportedProtocol() {
		t.Errorf("supported_protocol = %q, want %q", report.Gateway.SupportedProtocol, supportedProtocol())
	}
}

func TestDoctorGatewayTimeout(t *testing.T) {
	ts := fixtureServer(t, map[string]fixtureResponse{"/api/v1/hello": {body: helloBody(t, supportedProtocol(), "local"), delay: 300 * time.Millisecond}})
	report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 50 * time.Millisecond})
	if code != doctorExitFail {
		t.Fatalf("exit code = %d, want %d", code, doctorExitFail)
	}
	check := findCheck(t, report.Checks, "gateway")
	if check.Code != "gateway.timeout" {
		t.Fatalf("gateway code = %s, want gateway.timeout", check.Code)
	}
	if report.Gateway.Reachable {
		t.Error("a timed-out gateway must not be reported reachable")
	}
}

func TestDoctorHarnessFacts(t *testing.T) {
	ts, _ := testGateway(t)
	detector := fakeDetector{
		binaries: map[string]string{"omp": "/usr/local/bin/omp"},
		output:   map[string]string{"/usr/local/bin/omp": "omp 18.12.6"},
		paths:    map[string]bool{"/home/tester/.omp/agent/sessions": true},
		home:     "/home/tester",
	}

	t.Run("installed but not wired", func(t *testing.T) {
		report, code := doctor(context.Background(), doctorOptions{
			URL: ts.URL, Harness: "omp", Detector: detector, Timeout: 2 * time.Second,
		})
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 for a warning", code)
		}
		check := findCheck(t, report.Checks, "harness")
		if check.Status != statusWarn || check.Code != "harness.not_wired" {
			t.Fatalf("harness check = %s/%s, want warn/harness.not_wired", check.Status, check.Code)
		}
		if !strings.Contains(check.Suggestion, "amg connect --harness omp") {
			t.Errorf("suggestion = %q, want the executable connect command", check.Suggestion)
		}
		facts, ok := check.Facts.(harnessFacts)
		if !ok {
			t.Fatalf("harness facts missing")
		}
		if !facts.Installed || facts.Version != "18.12.6" || facts.BinaryPath != "/usr/local/bin/omp" {
			t.Errorf("facts = %+v, want the detected binary and version", facts)
		}
		if len(facts.DetectedPaths) != 1 {
			t.Errorf("detected paths = %v, want the registry-declared existing config path", facts.DetectedPaths)
		}
		if facts.Capabilities["register"] != "supported" {
			t.Errorf("capabilities = %v, want the registry capability facts", facts.Capabilities)
		}
		if len(facts.ActiveSessions) != 0 {
			t.Errorf("active sessions = %v, want none", facts.ActiveSessions)
		}
	})

	t.Run("installed and wired", func(t *testing.T) {
		registerTestSession(t, ts.URL, "sess-wired", "session", "omp", "/work/dir")
		report, _ := doctor(context.Background(), doctorOptions{
			URL: ts.URL, Harness: "omp", Detector: detector, Timeout: 2 * time.Second,
		})
		check := findCheck(t, report.Checks, "harness")
		if check.Status != statusOK || check.Code != "harness.wired" {
			t.Fatalf("harness check = %s/%s, want ok/harness.wired", check.Status, check.Code)
		}
	})

	t.Run("not installed", func(t *testing.T) {
		report, code := doctor(context.Background(), doctorOptions{
			URL: ts.URL, Harness: "omp", Detector: fakeDetector{home: "/home/tester"}, Timeout: 2 * time.Second,
		})
		if code != doctorExitFail {
			t.Fatalf("exit code = %d, want %d for a missing harness", code, doctorExitFail)
		}
		check := findCheck(t, report.Checks, "harness")
		if check.Status != statusFail || check.Code != "harness.not_installed" {
			t.Fatalf("harness check = %s/%s, want fail/harness.not_installed", check.Status, check.Code)
		}
		integration, ok := harness.Get("omp")
		if !ok {
			t.Fatal("omp must be a registered harness")
		}
		if !strings.Contains(check.Suggestion, integration.Install.InstallCommand) {
			t.Errorf("suggestion = %q, want the registry install command %q", check.Suggestion, integration.Install.InstallCommand)
		}
	})

	t.Run("unknown harness id", func(t *testing.T) {
		report, _ := doctor(context.Background(), doctorOptions{
			URL: ts.URL, Harness: "not-a-harness", Detector: detector, Timeout: 2 * time.Second,
		})
		check := findCheck(t, report.Checks, "harness")
		if check.Status != statusWarn || check.Code != "harness.unknown_id" {
			t.Fatalf("harness check = %s/%s, want warn/harness.unknown_id", check.Status, check.Code)
		}
	})
}

func TestDoctorHarnessFromRegisteredSession(t *testing.T) {
	ts, _ := testGateway(t)
	registerTestSession(t, ts.URL, "sess-auto", "session", "omp", "/work/dir")
	detector := fakeDetector{
		binaries: map[string]string{"omp": "/usr/local/bin/omp"},
		output:   map[string]string{"/usr/local/bin/omp": "omp 18.12.6"},
		home:     "/home/tester",
	}
	report, _ := doctor(context.Background(), doctorOptions{
		URL: ts.URL, Session: "sess-auto", Detector: detector, Timeout: 2 * time.Second,
	})
	check := findCheck(t, report.Checks, "harness")
	if check.Code != "harness.wired" {
		t.Fatalf("harness code = %s (%s), want harness.wired from the session's registered harness", check.Code, check.Detail)
	}
}

func TestDoctorTriggerOutcomes(t *testing.T) {
	session := "sess-triggers"
	triggerJSON := func(status string, createdAt time.Time) string {
		b, err := json.Marshal([]model.Trigger{{ID: "trg-1", Status: status, CreatedAt: createdAt}})
		if err != nil {
			t.Fatalf("failed to encode triggers: %v", err)
		}
		return string(b)
	}
	subscribers, err := json.Marshal([]model.Subscriber{{ID: session, Kind: "session", Harness: "omp", Status: "active"}})
	if err != nil {
		t.Fatalf("failed to encode subscribers: %v", err)
	}
	// The session's registered harness is probed by doctor, so a fake detector keeps
	// this trigger test independent of whether the runner has that harness installed.
	detector := fakeDetector{
		binaries: map[string]string{"omp": "/usr/local/bin/omp"},
		output:   map[string]string{"/usr/local/bin/omp": "omp 18.12.6"},
		home:     "/home/tester",
	}
	routesFor := func(status string, createdAt time.Time) map[string]fixtureResponse {
		return map[string]fixtureResponse{
			"/api/v1/hello":       {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/subscribers": {body: string(subscribers)},
			"/api/v1/subscribers/" + session + "/triggers": {body: triggerJSON(status, createdAt)},
			"/api/v1/runtimes": {body: "[]"},
		}
	}

	cases := []struct {
		name       string
		status     string
		created    time.Time
		wantStatus string
		wantCode   string
		wantExit   int
	}{
		{"recent failure", "failed", time.Now().Add(-time.Hour), statusFail, "triggers.failed", doctorExitFail},
		{"recent unknown", "unknown", time.Now().Add(-time.Hour), statusWarn, "triggers.unknown", 0},
		{"stale failure", "failed", time.Now().Add(-48 * time.Hour), statusOK, "triggers.ok", 0},
		{"started", "started", time.Now().Add(-time.Hour), statusOK, "triggers.ok", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := fixtureServer(t, routesFor(tc.status, tc.created))
			report, code := doctor(context.Background(), doctorOptions{
				URL: ts.URL, Session: session, Detector: detector, Timeout: 2 * time.Second,
			})
			if code != tc.wantExit {
				t.Fatalf("exit code = %d, want %d", code, tc.wantExit)
			}
			check := findCheck(t, report.Checks, "triggers")
			if check.Status != tc.wantStatus || check.Code != tc.wantCode {
				t.Fatalf("triggers check = %s/%s, want %s/%s (%s)", check.Status, check.Code, tc.wantStatus, tc.wantCode, check.Detail)
			}
		})
	}
}

func TestDoctorStorageBoundaries(t *testing.T) {
	t.Run("not specified", func(t *testing.T) {
		check := storageCheck(doctorOptions{URL: "http://127.0.0.1:17890"})
		if check.Status != statusUnknown || check.Code != "storage.not_specified" {
			t.Fatalf("storage check = %s/%s, want unknown/storage.not_specified", check.Status, check.Code)
		}
	})

	t.Run("remote gateway is never local storage", func(t *testing.T) {
		check := storageCheck(doctorOptions{URL: "http://192.0.2.10:17890", DataDir: t.TempDir()})
		if check.Status != statusUnknown || check.Code != "storage.remote_gateway" {
			t.Fatalf("storage check = %s/%s, want unknown/storage.remote_gateway", check.Status, check.Code)
		}
		if strings.Contains(check.Detail, "remoteDisk") {
			t.Errorf("detail = %q, must not present a local path as remote storage", check.Detail)
		}
	})

	t.Run("absent directory", func(t *testing.T) {
		check := storageCheck(doctorOptions{URL: "http://127.0.0.1:17890", DataDir: filepath.Join(t.TempDir(), "missing")})
		if check.Status != statusNotConfigured || check.Code != "storage.absent" {
			t.Fatalf("storage check = %s/%s, want not_configured/storage.absent", check.Status, check.Code)
		}
	})

	t.Run("unreadable directory is unknown not zero", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "state.db"), []byte("state"), 0o600); err != nil {
			t.Fatalf("failed to write state: %v", err)
		}
		if err := os.Chmod(dir, 0o000); err != nil {
			t.Fatalf("failed to chmod: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		check := storageCheck(doctorOptions{URL: "http://127.0.0.1:17890", DataDir: dir})
		if check.Status != statusUnknown || check.Code != "storage.unreadable" {
			t.Fatalf("storage check = %s/%s, want unknown/storage.unreadable", check.Status, check.Code)
		}
		if check.Facts != nil {
			t.Errorf("unreadable storage must not report byte facts: %+v", check.Facts)
		}
	})

	t.Run("path is a file", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "state.db")
		if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
			t.Fatalf("failed to write file: %v", err)
		}
		check := storageCheck(doctorOptions{URL: "http://127.0.0.1:17890", DataDir: file})
		if check.Status != statusFail || check.Code != "storage.not_a_directory" {
			t.Fatalf("storage check = %s/%s, want fail/storage.not_a_directory", check.Status, check.Code)
		}
	})

	t.Run("large directory warns", func(t *testing.T) {
		dir := t.TempDir()
		file, err := os.Create(filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("failed to create file: %v", err)
		}
		defer file.Close()
		if err := file.Truncate(storageWarnBytes + 1); err != nil {
			t.Fatalf("failed to size file: %v", err)
		}
		check := storageCheck(doctorOptions{URL: "http://127.0.0.1:17890", DataDir: dir})
		if check.Status != statusWarn || check.Code != "storage.large" {
			t.Fatalf("storage check = %s/%s, want warn/storage.large", check.Status, check.Code)
		}
	})
}

func TestDoctorConfigCheckIsReadOnly(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "valid.json")
	validBody := `{"agents":[{"id":"a1","title":"A","settings":{}}]}`
	if err := os.WriteFile(valid, []byte(validBody), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}
	check := configCheck(valid)
	if check.Status != statusOK || check.Code != "config.valid" {
		t.Fatalf("config check = %s/%s, want ok/config.valid (%s)", check.Status, check.Code, check.Detail)
	}
	after, err := os.ReadFile(valid)
	if err != nil {
		t.Fatalf("failed to read config back: %v", err)
	}
	if string(after) != validBody {
		t.Errorf("config file was modified by doctor: %q", after)
	}

	invalid := filepath.Join(dir, "invalid.json")
	if err := os.WriteFile(invalid, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}
	if check := configCheck(invalid); check.Status != statusFail || check.Code != "config.invalid" {
		t.Fatalf("invalid config check = %s/%s, want fail/config.invalid", check.Status, check.Code)
	}

	unknownField := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownField, []byte(`{"unknown":true}`), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}
	if check := configCheck(unknownField); check.Code != "config.invalid" {
		t.Fatalf("unknown field check = %s/%s, want config.invalid", check.Status, check.Code)
	}

	missingPlugin := filepath.Join(dir, "plugin.json")
	if err := os.WriteFile(missingPlugin, []byte(`{"plugins":["`+filepath.Join(dir, "no-such-plugin")+`"]}`), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}
	if check := configCheck(missingPlugin); check.Status != statusWarn || check.Code != "config.plugin_missing" {
		t.Fatalf("missing plugin check = %s/%s, want warn/config.plugin_missing", check.Status, check.Code)
	}

	if check := configCheck(""); check.Status != statusNotConfigured || check.Code != "config.not_specified" {
		t.Fatalf("empty path check = %s/%s, want not_configured/config.not_specified", check.Status, check.Code)
	}
}

func TestDoctorReportIsStableJSON(t *testing.T) {
	ts, dataDir := testGateway(t)
	report, _ := doctor(context.Background(), doctorOptions{URL: ts.URL, DataDir: dataDir, StateDir: t.TempDir(), Timeout: 5 * time.Second})
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("failed to encode report: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("report is not JSON: %v", err)
	}
	if decoded["schema"] != doctorSchema {
		t.Errorf("schema = %v, want %s", decoded["schema"], doctorSchema)
	}
	for _, key := range []string{"generated_at", "gateway", "summary", "checks"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("report is missing %q", key)
		}
	}
	checks, ok := decoded["checks"].([]any)
	if !ok {
		t.Fatalf("checks is not an array")
	}
	wantOrder := []string{
		"client.binding", "client.credential", "gateway", "protocol", "mode", "config",
		"storage", "vault",
		"harness",
		"runtime",
		"channels",
		"triggers", "mail_holds", "tasks",
	}
	if len(checks) != len(wantOrder) {
		t.Fatalf("checks length = %d, want %d", len(checks), len(wantOrder))
	}
	for i, id := range wantOrder {
		entry, ok := checks[i].(map[string]any)
		if !ok {
			t.Fatalf("check %d is not an object", i)
		}
		if entry["id"] != id {
			t.Errorf("check %d id = %v, want %s", i, entry["id"], id)
		}
		for _, key := range []string{"layer", "status", "code", "summary", "detail", "suggestion"} {
			if _, ok := entry[key]; !ok {
				t.Errorf("check %q is missing %q", id, key)
			}
		}
	}
}

func TestDoctorNeverPrintsCredential(t *testing.T) {
	const secret = "fac24-super-secret-token"
	var received string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/api/v1/hello":
			_, _ = w.Write([]byte(helloBody(t, supportedProtocol(), "local")))
		case "/api/v1/subscribers", "/api/v1/runtimes":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(secret), 0o600); err != nil {
		t.Fatalf("failed to write token: %v", err)
	}

	var runErr error
	out := captureStdout(t, func() {
		runErr = runDoctor([]string{"--json", "--url", ts.URL, "--token-file", tokenFile, "--timeout", "2s"})
	})
	if runErr != nil {
		t.Fatalf("runDoctor failed: %v", runErr)
	}
	if !strings.Contains(out, doctorSchema) {
		t.Fatalf("stdout is not a doctor report: %s", out)
	}
	if strings.Contains(out, secret) {
		t.Errorf("doctor printed the credential value")
	}
	if received != "Bearer "+secret {
		t.Errorf("gateway received Authorization %q, want the supplied bearer credential", received)
	}

	userinfoOut := captureStdout(t, func() {
		runErr = runDoctor([]string{"--json", "--url", "http://user:" + secret + "@" + strings.TrimPrefix(ts.URL, "http://"), "--timeout", "2s"})
	})
	if runErr != nil {
		t.Fatalf("runDoctor with userinfo URL failed: %v", runErr)
	}
	if strings.Contains(userinfoOut, secret) {
		t.Errorf("doctor printed a credential embedded in --url: %s", userinfoOut)
	}

	// A transport failure quotes the URL it dialled; it must be redacted too.
	downOut := captureStdout(t, func() {
		runErr = runDoctor([]string{"--json", "--url", "http://user:" + secret + "@" + strings.TrimPrefix(closedPort(t), "http://"), "--timeout", "1s"})
	})
	if !errors.As(runErr, &exitCodeError{}) {
		t.Fatalf("runDoctor against a closed port = %v, want the failure exit code", runErr)
	}
	if strings.Contains(downOut, secret) {
		t.Errorf("doctor printed a credential from an unreachable --url: %s", downOut)
	}
}

func TestDoctorRejectsUnreadableTokenFile(t *testing.T) {
	err := runDoctor([]string{"--json", "--token-file", filepath.Join(t.TempDir(), "missing-token")})
	if err == nil || !strings.Contains(err.Error(), "token file") {
		t.Fatalf("runDoctor with a missing token file = %v, want a token file error", err)
	}
	var exit exitCodeError
	if errors.As(err, &exit) {
		t.Fatalf("a broken invocation must exit 1, not %d", exit.Code)
	}
}

func TestDoctorHumanDefaultOutput(t *testing.T) {
	ts := fixtureServer(t, map[string]fixtureResponse{
		"/api/v1/hello":    {body: helloBody(t, supportedProtocol(), "local")},
		"/api/v1/runtimes": {body: "[]"},
		"/api/v1/channels": {body: `[{"app_id":"lark","supported":true,"resources":[{"resource_id":"c1","bound":false,"verified":false}]}]`},
		"/api/v1/diagnostics/summary": {body: `{
			"vault":{"state":"sealed","error":"missing key"},
			"mail_holds":{"held_total":2,"by_owner":{"repo.luna":2}},
			"tasks":{"active":1,"preparing":0,"orphaned_24h":0,"pending_effects":0,"unknown_effects":0},
			"triggers_24h":{"failed":0,"unknown":0},
			"storage":{"sqlite_ok":true,"jetstream_ok":true,"stream_msgs":1,"stream_bytes":100,"checkpoint_seq":1,"last_seq":1}
		}`},
	})
	var runErr error
	out := captureStdout(t, func() {
		runErr = runDoctor([]string{"--url", ts.URL, "--timeout", "2s"})
	})
	var exit exitCodeError
	if !errors.As(runErr, &exit) || exit.Code != doctorExitFail {
		t.Fatalf("runDoctor error = %v, want exitCodeError{%d}", runErr, doctorExitFail)
	}
	for _, want := range []string{
		"Config & Gateway (config)",
		"Core Storage & Vault (storage)",
		"Harness & Wake (harness)",
		"Runners & Launches (runners)",
		"Channels (channels)",
		"Delivery & Task Health (delivery)",
		"✓ gateway",
		"✗ vault",
		"! channels",
		"! mail_holds",
		"Next actions:",
		"amg vault --help",
		"amg resource bind lark c1 --owner <owner-id>",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("human doctor output missing %q:\n%s", want, out)
		}
	}
}

func TestDoctorOnlyLayers(t *testing.T) {
	ts := fixtureServer(t, map[string]fixtureResponse{
		"/api/v1/hello":    {body: helloBody(t, supportedProtocol(), "local")},
		"/api/v1/channels": {body: `[{"app_id":"lark","supported":true,"resources":[{"resource_id":"c1","owner_id":"repo.luna","bound":true,"verified":true}]}]`},
		"/api/v1/diagnostics/summary": {body: `{
			"vault":{"state":"sealed"},
			"storage":{"sqlite_ok":true,"jetstream_ok":true,"stream_msgs":1,"stream_bytes":100,"checkpoint_seq":1,"last_seq":1}
		}`},
	})
	// --only channels should skip vault (sealed), so exit code must be 0.
	var runErr error
	out := captureStdout(t, func() {
		runErr = runDoctor([]string{"--json", "--only", "channels", "--url", ts.URL, "--timeout", "2s"})
	})
	if runErr != nil {
		t.Fatalf("runDoctor --only channels failed: %v", runErr)
	}
	var report DoctorReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(report.Checks) != 1 || report.Checks[0].ID != "channels" || report.Checks[0].Status != statusOK {
		t.Fatalf("checks = %+v, want only verified channels", report.Checks)
	}
	if len(report.OnlyLayers) != 1 || report.OnlyLayers[0] != layerChannels {
		t.Errorf("only_layers = %v, want [channels]", report.OnlyLayers)
	}

	// Comma-separated layers run in dependency order and report fail from vault.
	out = captureStdout(t, func() {
		runErr = runDoctor([]string{"--json", "--only", "channels,storage", "--url", ts.URL, "--timeout", "2s"})
	})
	var exit exitCodeError
	if !errors.As(runErr, &exit) || exit.Code != doctorExitFail {
		t.Fatalf("runDoctor --only channels,storage = %v, want exit %d", runErr, doctorExitFail)
	}
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if len(report.Checks) != 3 || report.Checks[0].ID != "storage" || report.Checks[1].ID != "vault" || report.Checks[2].ID != "channels" {
		t.Fatalf("unexpected filtered checks order: %+v", report.Checks)
	}

	// Unknown layer must return usage error (exit 1, NOT exitCodeError).
	err := runDoctor([]string{"--only", "bogus", "--url", ts.URL})
	if err == nil || !strings.Contains(err.Error(), "unknown --only layer") {
		t.Fatalf("runDoctor --only bogus = %v, want unknown layer error", err)
	}
	if errors.As(err, &exit) {
		t.Fatalf("unknown --only layer must exit 1, not %d", exit.Code)
	}
}

func TestDoctorDiagnosticsSummaryAndChannelsChecks(t *testing.T) {
	t.Run("healthy full diagnostics", func(t *testing.T) {
		ts := fixtureServer(t, map[string]fixtureResponse{
			"/api/v1/hello":    {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/runtimes": {body: `[{"id":"rt-1","enabled":true,"online":true,"harnesses":["omp"]}]`},
			"/api/v1/channels": {body: `[{"app_id":"lark","supported":true,"resources":[{"resource_id":"c1","owner_id":"repo.luna","bound":true,"verified":true}]}]`},
			"/api/v1/diagnostics/summary": {body: `{
				"vault":{"state":"ready"},
				"mail_holds":{"held_total":0},
				"tasks":{"active":2,"preparing":1,"orphaned_24h":0,"pending_effects":0,"unknown_effects":0},
				"triggers_24h":{"failed":0,"unknown":0,"ids":[]},
				"storage":{"sqlite_ok":true,"jetstream_ok":true,"stream_msgs":10,"stream_bytes":2048,"checkpoint_seq":10,"last_seq":10}
			}`},
		})
		report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 2 * time.Second})
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (%+v)", code, report.Checks)
		}
		if c := findCheck(t, report.Checks, "storage"); c.Status != statusOK || c.Code != "storage.gateway_ok" {
			t.Errorf("storage = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "vault"); c.Status != statusOK || c.Code != "vault.ready" {
			t.Errorf("vault = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "channels"); c.Status != statusOK || c.Code != "channels.verified" {
			t.Errorf("channels = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "triggers"); c.Status != statusOK || c.Code != "triggers.ok" {
			t.Errorf("triggers = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "mail_holds"); c.Status != statusOK || c.Code != "mail_holds.clear" {
			t.Errorf("mail_holds = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "tasks"); c.Status != statusOK || c.Code != "tasks.ok" {
			t.Errorf("tasks = %s/%s", c.Status, c.Code)
		}
	})

	t.Run("unhealthy storage, unknown vault, unknown launches, bound unverified, held mail, unknown task effects", func(t *testing.T) {
		ts := fixtureServer(t, map[string]fixtureResponse{
			"/api/v1/hello":    {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/runtimes": {body: `[{"id":"rt-1","enabled":true,"online":true}]`},
			"/api/v1/channels": {body: `[{"app_id":"lark","supported":true,"resources":[{"resource_id":"c1","owner_id":"repo.luna","bound":true,"verified":false}]}]`},
			"/api/v1/diagnostics/summary": {body: `{
				"vault":{"state":"unknown","error":"corrupt envelope"},
				"mail_holds":{"held_total":3,"by_owner":{"repo.luna":2,"b":1}},
				"tasks":{"active":1,"preparing":0,"orphaned_24h":1,"pending_effects":1,"unknown_effects":2},
				"triggers_24h":{"failed":1,"unknown":2,"ids":["trg-a","trg-b"]},
				"storage":{"sqlite_ok":false,"jetstream_ok":true,"stream_msgs":10,"stream_bytes":2048,"checkpoint_seq":5,"last_seq":10}
			}`},
		})
		report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 2 * time.Second})
		if code != doctorExitFail {
			t.Fatalf("exit code = %d, want %d", code, doctorExitFail)
		}
		if c := findCheck(t, report.Checks, "storage"); c.Status != statusFail || c.Code != "storage.gateway_unhealthy" {
			t.Errorf("storage = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "vault"); c.Status != statusFail || c.Code != "vault.unknown" || c.NextAction == "" {
			t.Errorf("vault = %+v", c)
		}
		if c := findCheck(t, report.Checks, "runtime"); c.Status != statusWarn || c.Code != "runtime.unknown_launches" {
			t.Errorf("runtime = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "channels"); c.Status != statusWarn || c.Code != "channels.bound_unverified" {
			t.Errorf("channels = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "triggers"); c.Status != statusFail || c.Code != "triggers.failed" {
			t.Errorf("triggers = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "mail_holds"); c.Status != statusWarn || c.Code != "mail_holds.held" {
			t.Errorf("mail_holds = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "tasks"); c.Status != statusFail || c.Code != "tasks.unknown_effects" {
			t.Errorf("tasks = %s/%s", c.Status, c.Code)
		}
	})

	t.Run("checkpoint lag and task attention warn", func(t *testing.T) {
		ts := fixtureServer(t, map[string]fixtureResponse{
			"/api/v1/hello":    {body: helloBody(t, supportedProtocol(), "local")},
			"/api/v1/runtimes": {body: "[]"},
			"/api/v1/channels": {body: "[]"},
			"/api/v1/diagnostics/summary": {body: `{
				"vault":{"state":"ready"},
				"mail_holds":{"held_total":0},
				"tasks":{"active":1,"preparing":0,"orphaned_24h":0,"pending_effects":2,"unknown_effects":0},
				"storage":{"sqlite_ok":true,"jetstream_ok":true,"stream_msgs":2000,"stream_bytes":102400,"checkpoint_seq":500,"last_seq":2000}
			}`},
		})
		report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, Timeout: 2 * time.Second})
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 for warnings", code)
		}
		if c := findCheck(t, report.Checks, "storage"); c.Status != statusWarn || c.Code != "storage.checkpoint_lag" {
			t.Errorf("storage = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "channels"); c.Status != statusNotConfigured || c.Code != "channels.not_configured" {
			t.Errorf("channels = %s/%s", c.Status, c.Code)
		}
		if c := findCheck(t, report.Checks, "tasks"); c.Status != statusWarn || c.Code != "tasks.attention" {
			t.Errorf("tasks = %s/%s", c.Status, c.Code)
		}
	})
}

func TestDoctorExitCodeErrorCarriesFailureCode(t *testing.T) {
	ts := fixtureServer(t, map[string]fixtureResponse{"/api/v1/hello": {status: http.StatusForbidden}})
	err := runDoctor([]string{"--json", "--url", ts.URL, "--timeout", "2s"})
	var exit exitCodeError
	if !errors.As(err, &exit) {
		t.Fatalf("runDoctor error = %v, want an exitCodeError", err)
	}
	if exit.Code != doctorExitFail {
		t.Fatalf("exit code = %d, want %d", exit.Code, doctorExitFail)
	}
}

// A userinfo block is redacted whole: a raw '@' inside the credential must not
// leave its tail behind, a percent-encoded '@' is dropped with the block, and a
// URL that cannot be parsed is masked instead of echoed.
func TestDoctorRedactsWholeURLUserinfo(t *testing.T) {
	const secret = "fac24-super-secret-token"
	const tail = "pass-tail"
	ts, _ := testGateway(t)
	host := strings.TrimPrefix(ts.URL, "http://")
	cases := []struct {
		name    string
		gateway string
		fails   bool
	}{
		{"raw at inside the credential", "http://probe:" + secret + "@" + tail + "@" + host, false},
		{"percent-encoded at", "http://probe:p%40ss@" + host, false},
		{"unparseable url", "http://probe:" + secret + "@" + tail + "@" + host + ":notaport", true},
		{"invalid escape inside the credential", "http://probe:%ZZ@" + host, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var runErr error
			out := captureStdout(t, func() {
				runErr = runDoctor([]string{"--json", "--url", tc.gateway, "--timeout", "2s"})
			})
			if tc.fails {
				if !errors.As(runErr, &exitCodeError{}) {
					t.Fatalf("runDoctor error = %v, want the failure exit code", runErr)
				}
			} else if runErr != nil {
				t.Fatalf("runDoctor failed: %v", runErr)
			}
			for _, leaked := range []string{secret, tail, "p%40ss", "p@ss", "%ZZ"} {
				if strings.Contains(out, leaked) {
					t.Errorf("doctor printed %q from --url", leaked)
				}
			}
			var report DoctorReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("stdout is not a doctor report: %v", err)
			}
			if strings.Contains(report.Gateway.URL, "@") {
				t.Errorf("gateway.url still carries userinfo: %q", report.Gateway.URL)
			}
			if !tc.fails && report.Gateway.URL != ts.URL {
				t.Errorf("gateway.url = %q, want the endpoint without userinfo %q", report.Gateway.URL, ts.URL)
			}
		})
	}
}

func TestDoctorHarnessPluginDrift(t *testing.T) {
	ts, _ := testGateway(t)
	state := t.TempDir()
	root := t.TempDir()

	// Empty state dir emits no harness.plugins check.
	report, code := doctor(context.Background(), doctorOptions{URL: ts.URL, StateDir: state, Only: []string{layerHarness}, Timeout: 2 * time.Second})
	if code != 0 {
		t.Fatalf("clean doctor exit = %d, want 0", code)
	}
	for _, c := range report.Checks {
		if c.ID == "harness.plugins" {
			t.Fatalf("unexpected harness.plugins check with empty state dir: %+v", c)
		}
	}

	installLegacy := func(harnessID string) {
		integ, ok := harness.Get(harnessID)
		if !ok {
			t.Fatalf("missing harness %s", harnessID)
		}
		if _, err := setup.Setup(integ, setup.Options{
			Harness:    integ.ID,
			ConfigRoot: root,
			StateDir:   state,
			GatewayURL: ts.URL,
			AMGBinary:  "/usr/local/bin/amg",
			NoPrompt:   true,
		}); err != nil {
			t.Fatalf("setup %s failed: %v", harnessID, err)
		}
	}
	stripMeta := func(harnessID string) {
		recPath := filepath.Join(state, "records", harnessID+".json")
		raw, err := os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		var rec map[string]any
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		delete(rec, "installed_version")
		delete(rec, "artifact_digest")
		b, _ := json.MarshalIndent(rec, "", "  ")
		if err := os.WriteFile(recPath, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	installLegacy("claude-code")
	report, code = doctor(context.Background(), doctorOptions{URL: ts.URL, StateDir: state, Only: []string{layerHarness}, Timeout: 2 * time.Second})
	if code != 0 {
		t.Fatalf("up-to-date exit = %d, want 0", code)
	}
	c := findCheck(t, report.Checks, "harness.plugins")
	if c.Layer != layerHarness || c.Status != statusOK || c.Code != "harness.plugins_ok" {
		t.Fatalf("unexpected ok check: %+v", c)
	}

	// Gateway URL change surfaces gateway_url_mismatch drift warning.
	report, code = doctor(context.Background(), doctorOptions{URL: "http://127.0.0.1:29999", StateDir: state, Only: []string{layerHarness}, Timeout: 2 * time.Second})
	if code != 0 {
		t.Fatalf("url drift warn-only exit = %d, want 0", code)
	}
	c = findCheck(t, report.Checks, "harness.plugins")
	if c.Status != statusWarn || c.Code != "harness.plugin_drift" || !strings.Contains(c.Detail, "gateway_url_mismatch") || c.NextAction != "amg setup claude-code --upgrade" {
		t.Fatalf("unexpected gateway_url_mismatch check: %+v", c)
	}

	// Single drifted plugin suggests targeted upgrade.
	stripMeta("claude-code")
	report, code = doctor(context.Background(), doctorOptions{URL: ts.URL, StateDir: state, Only: []string{layerHarness}, Timeout: 2 * time.Second})
	if code != 0 {
		t.Fatalf("warn-only exit = %d, want 0", code)
	}
	c = findCheck(t, report.Checks, "harness.plugins")
	if c.Status != statusWarn || c.Code != "harness.plugin_drift" || c.TargetResource != "claude-code" || c.NextAction != "amg setup claude-code --upgrade" {
		t.Fatalf("unexpected single drift check: %+v", c)
	}

	// Multiple drifted plugins suggest --all --upgrade.
	installLegacy("omp")
	stripMeta("omp")
	report, code = doctor(context.Background(), doctorOptions{URL: ts.URL, StateDir: state, Only: []string{layerHarness}, Timeout: 2 * time.Second})
	if code != 0 {
		t.Fatalf("multi warn exit = %d, want 0", code)
	}
	c = findCheck(t, report.Checks, "harness.plugins")
	if c.Status != statusWarn || c.Code != "harness.plugin_drift" || c.NextAction != "amg setup --all --upgrade" {
		t.Fatalf("unexpected multi drift check: %+v", c)
	}
}
