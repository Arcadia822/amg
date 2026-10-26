package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// codexTestRequest is one local Codex create request with a distinctive
// instruction whose first line is what the pane is expected to echo.
func codexTestRequest(home, instruction string) RuntimeCreateRequest {
	return RuntimeCreateRequest{
		RequestID:   "rtreq_codex",
		TriggerID:   "trg_codex",
		Runtime:     RuntimeIDLocal,
		Harness:     "codex",
		Workspace:   filepath.Join(home, "workspace"),
		Instruction: instruction,
		GatewayURL:  "http://127.0.0.1:17890",
		Event: RuntimeEvent{
			ID:    "evt_codex_1",
			AppID: "github",
			Type:  "issues.opened",
			Summary: RuntimeSummary{
				Title: "Codex smoke",
				Body:  "Read the report",
			},
		},
	}
}

// TestCodexCreateDeliversTheInstructionThroughThePane proves the one delivery
// path a Codex TUI allows: the pane is awaited until its composer is visible,
// the instruction is pasted, the paste is confirmed in the pane, and only then
// Enter submits it -- in that order, exactly once.
func TestCodexCreateDeliversTheInstructionThroughThePane(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)
	req := codexTestRequest(home, "first line of the instruction\nsecond line")
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("failed to derive the session name: %v", err)
	}

	restoreTimeout := shortenCodexTimeouts(t, 2*time.Second, time.Second)
	defer restoreTimeout()
	counter := filepath.Join(t.TempDir(), "capture.counter")
	// The pane starts without the composer, then shows it, then echoes the typed
	// instruction -- readiness and delivery are both observable, never a sleep.
	captureBody := "\tc=$(cat " + shellQuote(counter) + " 2>/dev/null || echo 0); c=$((c+1)); echo $c > " + shellQuote(counter) + "\n" +
		"\tif [ \"$c\" -le 2 ]; then echo 'starting codex'; else echo '› " + codexInputProbe(composeOperatorMessage(req)) + "'; echo '? for shortcuts'; fi\n"

	script := writeFakeTern(t, fakeTernOptions{
		Listing:       listingJSON(sessionName, 42, 43, req.Workspace),
		Tree:          treeJSON(43, req.Workspace),
		Create:        `{"session":42,"tab":44,"block":43}`,
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
		CaptureBody:   captureBody,
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created, got %q (%s)", res.Status, res.Error)
	}
	if res.Error != "" {
		t.Errorf("delivery should have been confirmed, got note %q", res.Error)
	}
	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec.State != RuntimeStatusCreated {
		t.Fatalf("expected a created record, got %+v", rec)
	}

	// A multi-line argument spans the stand-in's line-delimited log, so the
	// delivery is proved from the recorded invocation text itself.
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("failed to read the invocation log: %v", err)
	}
	logText := string(rawLog)
	spec := sessionName + "/43"
	if strings.Count(logText, "send"+fakeArgSeparator+spec+fakeArgSeparator+"paste"+fakeArgSeparator) != 1 {
		t.Errorf("expected exactly one paste into this run's pane %q:\n%q", spec, logText)
	}
	if !strings.Contains(logText, "[AMG] Event ID: evt_codex_1") {
		t.Errorf("the paste must carry the composed instruction, got:\n%s", logText)
	}
	if strings.Count(logText, "send"+fakeArgSeparator+spec+fakeArgSeparator+"keys"+fakeArgSeparator+"Enter") != 1 {
		t.Errorf("expected exactly one submit with Enter:\n%s", logText)
	}
	pasteIndex := strings.Index(logText, fakeArgSeparator+"paste"+fakeArgSeparator)
	enterIndex := strings.Index(logText, fakeArgSeparator+"keys"+fakeArgSeparator+"Enter")
	if pasteIndex < 0 || enterIndex < 0 || enterIndex < pasteIndex {
		t.Errorf("the instruction must be pasted before it is submitted (paste=%d enter=%d)", pasteIndex, enterIndex)
	}

	// The hooks and the bridge are this run's private material, deployed beside
	// the launch script.
	runDir := filepath.Join(home, RemoteDirectory, sessionName)
	for _, name := range []string{"codex-hooks/session_start.sh", "codex-hooks/session_end.sh", "codex-hooks/amg_mcp_bridge.py"} {
		info, statErr := os.Stat(filepath.Join(runDir, name))
		if statErr != nil {
			t.Fatalf("expected the deployed %s: %v", name, statErr)
		}
		if mode := info.Mode().Perm(); mode != 0o600 {
			t.Errorf("%s must be private, got %o", name, mode)
		}
	}
	launch, err := os.ReadFile(filepath.Join(runDir, "launch.sh"))
	if err != nil {
		t.Fatalf("failed to read the launch script: %v", err)
	}
	launchText := string(launch)
	for _, want := range []string{
		"--dangerously-bypass-hook-trust",
		"check_for_update_on_startup=false",
		"hooks={SessionStart=",
		"hooks={SessionStart=[{hooks=[{type=\"command\",command=\"/bin/bash ",
		"mcp_servers.amg={command=\"python3\"",
		filepath.Join(runDir, "codex-hooks", "amg_mcp_bridge.py"),
		"/fake/codex",
		"amg_codex_status=$?",
		"/bin/bash " + shellQuote(filepath.Join(runDir, "codex-hooks", "session_end.sh")) + " \"$amg_codex_status\"",
		"exit \"$amg_codex_status\"",
	} {
		if !strings.Contains(launchText, want) {
			t.Errorf("the launch script is missing %q:\n%s", want, launchText)
		}
	}
	// A TUI quit detaches the thread, so Codex never dispatches SessionEnd; the
	// end is reported from the exit of the process this launch script owns.
	if strings.Contains(launchText, "SessionEnd=") {
		t.Errorf("the launch must not register a SessionEnd hook Codex never runs on quit:\n%s", launchText)
	}
	codexIndex := strings.Index(launchText, "/fake/codex")
	reportIndex := strings.Index(launchText, "amg_codex_status=$?")
	exitIndex := strings.Index(launchText, "exit \"$amg_codex_status\"")
	if codexIndex < 0 || reportIndex < codexIndex || exitIndex < reportIndex {
		t.Errorf("the end report must run after the Codex process exits (codex=%d report=%d exit=%d):\n%s", codexIndex, reportIndex, exitIndex, launchText)
	}
	if strings.Contains(launchText, " < ") {
		t.Errorf("a Codex TUI cannot read a redirected stdin; the launch script must not redirect one:\n%s", launchText)
	}
	// The instruction itself never travels in a native command line.
	if strings.Contains(launchText, "first line of the instruction") {
		t.Errorf("the instruction must not appear in the launch script:\n%s", launchText)
	}
}

// TestCodexCreateConfirmsACollapsedPasteByItsPlaceholder proves that a paste
// Codex renders as its own "[Pasted Content N chars]" placeholder still confirms
// delivery and is submitted exactly once, instead of being left unsubmitted as
// an invisible paste.
func TestCodexCreateConfirmsACollapsedPasteByItsPlaceholder(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)
	req := codexTestRequest(home, strings.Repeat("one long instruction line\n", 40))
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("failed to derive the session name: %v", err)
	}

	restoreTimeout := shortenCodexTimeouts(t, 2*time.Second, 3*time.Second)
	defer restoreTimeout()
	placeholder := codexPastePlaceholder(composeOperatorMessage(req))
	counter := filepath.Join(t.TempDir(), "capture.counter")
	captureBody := "\tc=$(cat " + shellQuote(counter) + " 2>/dev/null || echo 0); c=$((c+1)); echo $c > " + shellQuote(counter) + "\n" +
		"\tif [ \"$c\" -le 2 ]; then echo 'starting codex'; else echo '› " + placeholder + "'; echo '? for shortcuts'; fi\n"

	script := writeFakeTern(t, fakeTernOptions{
		Listing:       listingJSON(sessionName, 42, 43, req.Workspace),
		Tree:          treeJSON(43, req.Workspace),
		Create:        `{"session":42,"tab":44,"block":43}`,
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
		CaptureBody:   captureBody,
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created, got %q (%s)", res.Status, res.Error)
	}
	if res.Error != "" {
		t.Errorf("the collapsed paste must be confirmed, got note %q", res.Error)
	}
	if rec, ok := journal.GetRecord(req.RequestID); !ok || rec.State != RuntimeStatusCreated {
		t.Fatalf("expected a created record, got %+v", rec)
	}
	rawLog, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("failed to read the invocation log: %v", err)
	}
	logText := string(rawLog)
	spec := sessionName + "/43"
	if strings.Count(logText, "send"+fakeArgSeparator+spec+fakeArgSeparator+"paste"+fakeArgSeparator) != 1 {
		t.Errorf("expected exactly one paste into this run's pane %q:\n%q", spec, logText)
	}
	if strings.Count(logText, "send"+fakeArgSeparator+spec+fakeArgSeparator+"keys"+fakeArgSeparator+"Enter") != 1 {
		t.Errorf("expected exactly one submit with Enter:\n%s", logText)
	}
}

// TestCodexCreateRecordsADeliveryFailureWithoutRejectingTheSession proves a pane
// that never shows its composer is reported as an unconfirmed delivery beside a
// created session, instead of being typed into blind or reported as a rejection.
func TestCodexCreateRecordsADeliveryFailureWithoutRejectingTheSession(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	enableInvocationLog(t)
	restoreTimeout := shortenCodexTimeouts(t, 1500*time.Millisecond, time.Second)
	defer restoreTimeout()
	req := codexTestRequest(home, "never delivered")
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("failed to derive the session name: %v", err)
	}
	script := writeFakeTern(t, fakeTernOptions{
		Listing:       listingJSON(sessionName, 42, 43, req.Workspace),
		Tree:          treeJSON(43, req.Workspace),
		Create:        `{"session":42,"tab":44,"block":43}`,
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
		CaptureBody:   "\techo 'starting codex'\n",
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	start := time.Now()
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("a live session stays created even when delivery is unconfirmed, got %q (%s)", res.Status, res.Error)
	}
	if !strings.Contains(res.Error, "composer") {
		t.Errorf("the diagnostic must name the unconfirmed composer, got %q", res.Error)
	}
	if elapsed := time.Since(start); elapsed < codexComposerTimeout {
		t.Errorf("readiness must be awaited, not assumed: returned after %s", elapsed)
	}
	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec.State != RuntimeStatusCreated || !strings.Contains(rec.Error, "composer") {
		t.Errorf("the record must keep the delivery diagnostic, got %+v", rec)
	}
}

// TestCodexHookScriptsRegisterTheSessionAndReportItsEnd proves the shipped
// SessionStart hook posts a gateway-acceptable Subscriber for the session id
// Codex hands it, and that the end report names exactly that id once, with the
// process-exited reason the launch script observed.
func TestCodexHookScriptsRegisterTheSessionAndReportItsEnd(t *testing.T) {
	var mu sync.Mutex
	var registrations []map[string]any
	var ended []string
	var endBodies []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == "POST" && r.URL.Path == "/api/v1/sessions":
			var body map[string]any
			decoder := json.NewDecoder(r.Body)
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&body); err != nil {
				t.Errorf("the hook posted a body the gateway would reject: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			registrations = append(registrations, body)
			_, _ = w.Write([]byte(`{"id":"ok"}`))
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/end"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			ended = append(ended, strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/sessions/"), "/end"))
			endBodies = append(endBodies, body)
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	req := codexTestRequest(t.TempDir(), "instruction")
	req.Workspace = "/tmp/ws"
	material, err := loadCodexMaterial(req, srv.URL)
	if err != nil {
		t.Fatalf("failed to render the codex material: %v", err)
	}
	dir := t.TempDir()
	for name, content := range material {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatalf("failed to write %s: %v", name, err)
		}
	}

	payload := `{"session_id":"01a17712-cc57-70e0-b3e2-209a89d74cd5","transcript_path":"/tmp/t.jsonl","cwd":"/tmp/ws","hook_event_name":"SessionStart","source":"startup"}`
	out, err := exec.Command("/bin/bash", filepath.Join(dir, "session_start.sh")).CombinedOutput()
	if err == nil {
		t.Fatalf("a hook without a payload on stdin must fail, got %s", out)
	}
	command := exec.Command("/bin/bash", filepath.Join(dir, "session_start.sh"))
	command.Stdin = strings.NewReader(payload)
	if out, err := command.CombinedOutput(); err != nil {
		t.Fatalf("the SessionStart hook failed: %v (%s)", err, out)
	}
	mu.Lock()
	if len(registrations) != 1 {
		t.Fatalf("expected one registration, got %d", len(registrations))
	}
	body := registrations[0]
	mu.Unlock()
	if body["id"] != "01a17712-cc57-70e0-b3e2-209a89d74cd5" || body["kind"] != "session" || body["harness"] != "codex" {
		t.Errorf("registration identity is wrong: %+v", body)
	}
	if body["trigger_id"] != "trg_codex" || body["workspace"] != "/tmp/ws" || body["launch_bound"] != true {
		t.Errorf("registration must carry the frozen trigger binding: %+v", body)
	}
	settings, ok := body["launch_settings"].(map[string]any)
	if !ok || settings["runtime"] != RuntimeIDLocal || settings["harness"] != "codex" || settings["workspace"] != "/tmp/ws" {
		t.Errorf("registration must carry the launch settings: %+v", body)
	}
	idFile := filepath.Join(dir, "codex-session.id")
	info, err := os.Stat(idFile)
	if err != nil {
		t.Fatalf("the hook must record the authoritative id: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("the id file must be private, got %o", mode)
	}
	if content, _ := os.ReadFile(idFile); strings.TrimSpace(string(content)) != "01a17712-cc57-70e0-b3e2-209a89d74cd5" {
		t.Errorf("the id file must hold the authoritative session id, got %q", content)
	}

	// The launch script reports the end once the Codex process it owns has
	// exited, handing the reporter that process's wait status.
	if out, err := exec.Command("/bin/bash", filepath.Join(dir, "session_end.sh"), "0").CombinedOutput(); err != nil {
		t.Fatalf("the end report failed: %v (%s)", err, out)
	}
	mu.Lock()
	if len(ended) != 1 || ended[0] != "01a17712-cc57-70e0-b3e2-209a89d74cd5" {
		t.Fatalf("the report must end exactly the registered session, got %v", ended)
	}
	if endBodies[0]["reason"] != "process-exited" || endBodies[0]["exit_status"] != "0" {
		t.Errorf("the report must name its own source and wait status, got %+v", endBodies[0])
	}
	mu.Unlock()

	// A repeated exit is not a second end: the run's report is settled once.
	if out, err := exec.Command("/bin/bash", filepath.Join(dir, "session_end.sh"), "0").CombinedOutput(); err != nil {
		t.Fatalf("a repeated end report failed: %v (%s)", err, out)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ended) != 1 {
		t.Errorf("a repeated exit must not report the end again, got %v", ended)
	}
}

// TestCodexLaunchScriptReportsTheEndOfTheOwnedProcess proves the end of a
// managed Codex run is the exit of the process this provider launched: the
// launch script reports it once, carries the wait status (a crash included),
// reports nothing when no registration was accepted, and never repeats it for
// the same run.
func TestCodexLaunchScriptReportsTheEndOfTheOwnedProcess(t *testing.T) {
	type endReport struct {
		id   string
		body map[string]any
	}
	var mu sync.Mutex
	var reports []endReport
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method != "POST" || !strings.HasSuffix(r.URL.Path, "/end") {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		reports = append(reports, endReport{
			id:   strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/sessions/"), "/end"),
			body: body,
		})
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	req := codexTestRequest(t.TempDir(), "instruction")
	req.Workspace = "/tmp/ws"
	material, err := loadCodexMaterial(req, srv.URL)
	if err != nil {
		t.Fatalf("failed to render the codex material: %v", err)
	}
	writeMaterial := func(dir string) {
		for name, content := range material {
			if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
				t.Fatalf("failed to write %s: %v", name, err)
			}
		}
	}
	launchWith := func(hooksDir string, status int) string {
		codex := filepath.Join(t.TempDir(), "codex")
		if err := os.WriteFile(codex, []byte(fmt.Sprintf("#!/bin/sh\nexit %d\n", status)), 0o700); err != nil {
			t.Fatalf("failed to write the fake codex: %v", err)
		}
		path := filepath.Join(t.TempDir(), "launch.sh")
		if err := os.WriteFile(path, codexLaunchScript(nil, codex, nil, hooksDir, "/tmp/ws"), 0o600); err != nil {
			t.Fatalf("failed to write the launch script: %v", err)
		}
		return path
	}
	runLaunch := func(script string) int {
		err := exec.Command("/bin/sh", script).Run()
		if err == nil {
			return 0
		}
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("the launch script could not be run: %v", err)
		}
		return exitErr.ExitCode()
	}

	// A registered run whose process crashes: the end still arrives, with the
	// observed status, and the launch keeps that status as its own exit.
	dir := t.TempDir()
	writeMaterial(dir)
	if err := os.WriteFile(filepath.Join(dir, "codex-session.id"), []byte("01a17712-cc57-70e0-b3e2-209a89d74cd5\n"), 0o600); err != nil {
		t.Fatalf("failed to write the id file: %v", err)
	}
	script := launchWith(dir, 7)
	if code := runLaunch(script); code != 7 {
		t.Errorf("the launch script must carry the process exit status, got %d", code)
	}
	mu.Lock()
	if len(reports) != 1 || reports[0].id != "01a17712-cc57-70e0-b3e2-209a89d74cd5" {
		t.Fatalf("the launch must end exactly the registered session, got %+v", reports)
	}
	if reports[0].body["reason"] != "process-exited" || reports[0].body["exit_status"] != "7" {
		t.Errorf("the report must carry the observed exit, got %+v", reports[0].body)
	}
	mu.Unlock()

	// The same run exiting again reports nothing new.
	if code := runLaunch(script); code != 7 {
		t.Errorf("a repeated launch must still carry the exit status, got %d", code)
	}
	mu.Lock()
	if len(reports) != 1 {
		t.Errorf("a repeated exit must not report the end again, got %+v", reports)
	}
	mu.Unlock()

	// No accepted registration means there is no end the gateway could be told.
	unregistered := t.TempDir()
	writeMaterial(unregistered)
	if code := runLaunch(launchWith(unregistered, 0)); code != 0 {
		t.Errorf("a clean exit must be carried through, got %d", code)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 1 {
		t.Errorf("a run with no registered session must not report an end, got %+v", reports)
	}
}

// TestCodexMCPBridgeAnswersImmediatelyAndBindsCallsToTheTurnSession proves the
// bridge can be ready at Codex boot (the catalog is snapshotted at turn start)
// while binding each tool call to the authoritative session id Codex itself
// supplies in the call metadata.
func TestCodexMCPBridgeAnswersImmediatelyAndBindsCallsToTheTurnSession(t *testing.T) {
	var mu sync.Mutex
	var sessionHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/v1/tool-schemas":
			_, _ = w.Write([]byte(`[{"name":"amg_open","description":"Open an event","inputSchema":{"type":"object","properties":{"event_id":{"type":"string"}},"required":["event_id"]}}]`))
		case r.Method == "POST" && r.URL.Path == "/api/v1/tools/amg_open":
			sessionHeaders = append(sessionHeaders, r.Header.Get("X-AMG-Session-ID"))
			_, _ = w.Write([]byte(`{"state":{"seen":true}}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	req := codexTestRequest(t.TempDir(), "instruction")
	material, err := loadCodexMaterial(req, srv.URL)
	if err != nil {
		t.Fatalf("failed to render the codex material: %v", err)
	}
	dir := t.TempDir()
	bridgePath := filepath.Join(dir, "amg_mcp_bridge.py")
	if err := os.WriteFile(bridgePath, material["amg_mcp_bridge.py"], 0o600); err != nil {
		t.Fatalf("failed to write the bridge: %v", err)
	}

	command := exec.Command("python3", bridgePath)
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatalf("bridge stdin: %v", err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("bridge stdout: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatalf("failed to start the bridge: %v", err)
	}
	defer func() { _ = command.Process.Kill(); _ = command.Wait() }()

	frames := []string{
		`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"amg_open","arguments":{"event_id":"evt_codex_1"},"_meta":{"x-codex-turn-metadata":{"session_id":"sess-authoritative-1"}}}}`,
	}
	for _, frame := range frames {
		if _, err := fmt.Fprintln(stdin, frame); err != nil {
			t.Fatalf("failed to write a frame: %v", err)
		}
	}

	decoder := json.NewDecoder(stdout)
	wantIDs := map[float64]bool{}
	for i := 0; i < 3; i++ {
		var reply struct {
			ID     *float64 `json:"id"`
			Result struct {
				Tools   []map[string]any `json:"tools"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
			Error any `json:"error"`
		}
		if err := decoder.Decode(&reply); err != nil {
			t.Fatalf("the bridge did not answer frame %d: %v", i, err)
		}
		if reply.Error != nil {
			t.Fatalf("the bridge answered an error: %+v", reply.Error)
		}
		if reply.ID != nil {
			wantIDs[*reply.ID] = true
		}
		if reply.ID != nil && *reply.ID == 1 && len(reply.Result.Tools) != 1 {
			t.Errorf("tools/list must serve the gateway's own schemas, got %+v", reply.Result.Tools)
		}
		if reply.ID != nil && *reply.ID == 2 {
			if len(reply.Result.Content) != 1 || !strings.Contains(reply.Result.Content[0].Text, "seen") {
				t.Errorf("the tool call must return the gateway's own answer, got %+v", reply.Result)
			}
		}
	}
	for _, id := range []float64{0, 1, 2} {
		if !wantIDs[id] {
			t.Errorf("the bridge never answered frame %v", id)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sessionHeaders) != 1 || sessionHeaders[0] != "sess-authoritative-1" {
		t.Errorf("the tool call must carry the authoritative session id from the call metadata, got %v", sessionHeaders)
	}
}

// shortenCodexTimeouts installs shorter readiness bounds for one test and
// restores the production values afterwards.
func shortenCodexTimeouts(t *testing.T, composer, echo time.Duration) func() {
	t.Helper()
	previousComposer, previousEcho := codexComposerTimeout, codexInputEchoTimeout
	codexComposerTimeout, codexInputEchoTimeout = composer, echo
	return func() {
		codexComposerTimeout, codexInputEchoTimeout = previousComposer, previousEcho
	}
}
