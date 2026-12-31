package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

type fakeTmuxOptions struct {
	SessionID     string
	PaneID        string
	Workspace     string
	CreatedMarker string
	NoServer      bool
	CaptureBody   string
}

func writeFakeTmux(t *testing.T, opts fakeTmuxOptions) string {
	t.Helper()
	sid := opts.SessionID
	if sid == "" {
		sid = "$0"
	}
	pid := opts.PaneID
	if pid == "" {
		pid = "%0"
	}
	marker := opts.CreatedMarker
	if marker == "" {
		marker = filepath.Join(t.TempDir(), "tmux-created")
	}

	captureBranch := "\techo '› Ask Codex to do anything'\n\techo '? for shortcuts'\n"
	if opts.CaptureBody != "" {
		captureBranch = opts.CaptureBody
	}

	noServerCheck := ""
	if opts.NoServer {
		noServerCheck = `
	if [ ! -f ` + shellQuote(marker) + ` ]; then
		echo "no server running on /tmp/tmux-1000/default" >&2
		exit 1
	fi`
	}

	body := `#!/bin/sh
if [ -n "$FAKE_TERN_LOG" ]; then
	printf '%s\036' "$@" >> "$FAKE_TERN_LOG"
	printf '\n' >> "$FAKE_TERN_LOG"
fi
case "$1" in
-V)
	echo "tmux 3.8 (fake)"
	;;
list-sessions)` + noServerCheck + `
	if [ -f ` + shellQuote(marker) + ` ]; then
		sname=$(cat ` + shellQuote(marker) + `)
		printf '%s\t%s\n' ` + shellQuote(sid) + ` "$sname"
	fi
	;;
list-panes)` + noServerCheck + `
	if [ -f ` + shellQuote(marker) + ` ]; then
		sname=$(cat ` + shellQuote(marker) + `)
		if [ "$2" = "-a" ]; then
			printf '%s\t%s\t0\n' ` + shellQuote(pid) + ` ` + shellQuote(opts.Workspace) + `
		else
			printf '%s\t%s\t0\t/bin/sh /home/fake/` + RemoteDirectory + `/%s/launch.sh\n' ` + shellQuote(pid) + ` ` + shellQuote(opts.Workspace) + ` "$sname"
		fi
	fi
	;;
new-session)
	sname=""
	prev=""
	for arg in "$@"; do
		if [ "$prev" = "-s" ]; then
			sname="$arg"
			break
		fi
		prev="$arg"
	done
	printf '%s' "$sname" > ` + shellQuote(marker) + `
	printf '%s\t%s\n' ` + shellQuote(sid) + ` ` + shellQuote(pid) + `
	;;
set-option)
	;;
load-buffer)
	if [ -n "$FAKE_TMUX_BUFFER_FILE" ]; then
		cat > "$FAKE_TMUX_BUFFER_FILE"
	else
		cat >/dev/null
	fi
	;;
paste-buffer|send-keys)
	;;
capture-pane)
` + captureBranch + `	;;
*)
	echo "fake tmux: unexpected arguments: $*" >&2
	exit 2
	;;
esac
exit 0
`
	return writeScript(t, t.TempDir(), "fake-tmux", body)
}

func withLocalTmux(tmuxPath, agyPath string, extraEnv [][2]string) func(*ProviderConfig) {
	return func(cfg *ProviderConfig) {
		cfg.LocalTmuxPath = tmuxPath
		cfg.Targets[RuntimeIDTmuxLocal] = TargetConfig{
			ID:        RuntimeIDTmuxLocal,
			Name:      "Local tmux",
			Backend:   BackendTmux,
			TmuxPath:  tmuxPath,
			OMPPath:   "/fake/omp",
			CodexPath: "/fake/codex",
			AgyPath:   agyPath,
			ExtraEnv:  extraEnv,
		}
	}
}

func withLocalAgy(agyPath string) func(*ProviderConfig) {
	return func(cfg *ProviderConfig) {
		tc := cfg.Targets[RuntimeIDLocal]
		tc.AgyPath = agyPath
		cfg.Targets[RuntimeIDLocal] = tc
	}
}

func agyTestRequest(runtimeID, home, instruction string, args ...string) RuntimeCreateRequest {
	return RuntimeCreateRequest{
		RequestID:   "rtreq_agy_1",
		TriggerID:   "trg_agy_1",
		Runtime:     runtimeID,
		Harness:     "agy",
		Workspace:   filepath.Join(home, "workspace"),
		Args:        args,
		Instruction: instruction,
		GatewayURL:  "http://127.0.0.1:17890",
		Event: RuntimeEvent{
			ID:      "evt_agy_1",
			AppID:   "task",
			Type:    "task.assigned",
			Channel: "task.task_123",
			Summary: RuntimeSummary{Title: "Implement auth", Body: "Check auth tests"},
		},
	}
}

func widenProbeTimeouts(t *testing.T, d time.Duration) {
	t.Helper()
	prevStatus, prevLookup := statusProbeTimeout, requestStatusLookupTimeout
	statusProbeTimeout = d
	requestStatusLookupTimeout = d
	t.Cleanup(func() {
		statusProbeTimeout = prevStatus
		requestStatusLookupTimeout = prevLookup
	})
}

func TestAgyLaunchOnTernLocalWithSwarmFlag(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)

	req := agyTestRequest(RuntimeIDLocal, home, "Inspect auth handlers", "--amg-swarm", "--model", "pro", "--dangerously-skip-permissions")
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("session name: %v", err)
	}
	script := writeFakeTern(t, fakeTernOptions{
		Listing:       listingJSON(sessionName, 71, 72, req.Workspace),
		Tree:          treeJSON(72, req.Workspace),
		Create:        `{"session":71,"tab":73,"block":72}`,
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
	})
	provider, _, _ := newTestProvider(t, withLocalTern(script, nil), withLocalAgy("/fake/bin/agy"))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleCreateSession error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created, got %q (%s)", res.Status, res.Error)
	}

	runDir := filepath.Join(home, RemoteDirectory, sessionName)
	inputBytes, err := os.ReadFile(filepath.Join(runDir, "initial-input.md"))
	if err != nil {
		t.Fatalf("read initial-input.md: %v", err)
	}
	inputText := string(inputBytes)
	if !strings.HasPrefix(inputText, "/swarm Inspect auth handlers\n\n[AMG] Event ID: evt_agy_1") {
		t.Fatalf("swarm prompt must start at byte 0 with /swarm, got:\n%q", inputText)
	}
	if info, err := os.Stat(filepath.Join(runDir, "initial-input.md")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("initial-input.md must be 0600, err=%v", err)
	}

	launchBytes, err := os.ReadFile(filepath.Join(runDir, "launch.sh"))
	if err != nil {
		t.Fatalf("read launch.sh: %v", err)
	}
	launchText := string(launchBytes)
	if strings.Contains(launchText, "--amg-swarm") {
		t.Errorf("launch.sh must strip --amg-swarm from agy argv:\n%s", launchText)
	}
	if !strings.Contains(launchText, "unset ANTIGRAVITY_CONVERSATION_ID ANTIGRAVITY_LS_ADDRESS ANTIGRAVITY_CSRF_TOKEN ANTIGRAVITY_AGENTAPI_EXE") {
		t.Errorf("launch.sh must clear outer ANTIGRAVITY_* vars:\n%s", launchText)
	}
	if !strings.Contains(launchText, "exec /fake/bin/agy --model pro --dangerously-skip-permissions -i \"$amg_agy_prompt\"") {
		t.Errorf("unexpected agy exec line in launch.sh:\n%s", launchText)
	}

	// agy uses -i "$amg_agy_prompt", never pane typing.
	for _, inv := range readInvocations(t, logPath) {
		if len(inv) > 0 && inv[0] == "send" {
			t.Errorf("agy launch must not send pane keystrokes, got %v", inv)
		}
	}
}

func TestAgySwarmHoistsLeadingSlashSwarmInstructionWithoutDuplicating(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	req := agyTestRequest(RuntimeIDLocal, home, "/swarm   Fix flaky CI tests", "--amg-swarm")
	_, prompt, swarmMode := prepareAgyLaunch(req)
	if !swarmMode {
		t.Fatalf("expected swarmMode=true")
	}
	if !strings.HasPrefix(prompt, "/swarm Fix flaky CI tests\n\n[AMG] Event ID: evt_agy_1") {
		t.Fatalf("unexpected hoisted prompt:\n%q", prompt)
	}
	if strings.Contains(prompt[len("/swarm "):], "/swarm") {
		t.Fatalf("prompt duplicated /swarm:\n%q", prompt)
	}

	plainReq := agyTestRequest(RuntimeIDLocal, home, "Normal task")
	_, plainPrompt, plainSwarm := prepareAgyLaunch(plainReq)
	if plainSwarm {
		t.Fatalf("expected swarmMode=false for normal prompt")
	}
	if !strings.HasPrefix(plainPrompt, "[AMG] Event ID: evt_agy_1") {
		t.Fatalf("normal prompt should keep standard [AMG] header first, got:\n%q", plainPrompt)
	}

	teamReq := agyTestRequest(RuntimeIDLocal, home, "Build BYOK tenant module", "--amg-teamwork", "--model", "pro")
	teamArgs, teamPrompt, teamMode := prepareAgyLaunch(teamReq)
	if !teamMode {
		t.Fatalf("expected slashMode=true for --amg-teamwork")
	}
	if len(teamArgs) != 2 || teamArgs[0] != "--model" || teamArgs[1] != "pro" {
		t.Fatalf("must strip --amg-teamwork from agy args, got %v", teamArgs)
	}
	if !strings.HasPrefix(teamPrompt, "/teamwork Build BYOK tenant module\n\n[AMG] Event ID: evt_agy_1") {
		t.Fatalf("unexpected teamwork prompt:\n%q", teamPrompt)
	}
}

func TestAgyRejectedOnRemoteTernTargets(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	provider, _, _ := newTestProvider(t)

	for _, runtimeID := range []string{RuntimeIDHostC1, RuntimeIDBoxC1} {
		req := agyTestRequest(runtimeID, home, "Do work")
		res, err := provider.HandleCreateSession(context.Background(), req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status != RuntimeStatusRejected {
			t.Fatalf("expected rejection for agy on %s, got %q", runtimeID, res.Status)
		}
	}
}

func TestTmuxLocalStatusFindZeroIDsAndEntry(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)

	req := agyTestRequest(RuntimeIDTmuxLocal, home, "Coordinate fix", "--amg-swarm")
	tmuxScript := writeFakeTmux(t, fakeTmuxOptions{
		SessionID: "$0",
		PaneID:    "%0",
		Workspace: req.Workspace,
		NoServer:  true,
	})
	provider, journal, _ := newTestProvider(t, withLocalTmux(tmuxScript, "/fake/bin/agy", nil))

	statusRes, err := provider.HandleStatus(context.Background(), RuntimeStatusParams{RuntimeID: RuntimeIDTmuxLocal})
	if err != nil {
		t.Fatalf("HandleStatus error: %v", err)
	}
	if !statusRes.Online || statusRes.State != "running" {
		t.Fatalf("expected tmux-local online even without running server, got %+v", statusRes)
	}

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleCreateSession error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created with $0/%%0 ids, got %q (%s)", res.Status, res.Error)
	}

	sessionName, _ := TernSessionName(req.RequestID)
	wantRef := fmt.Sprintf("tmux:%s:%s:%%0", RuntimeIDTmuxLocal, sessionName)
	if res.SessionRef != wantRef {
		t.Fatalf("unexpected SessionRef: got %q, want %q", res.SessionRef, wantRef)
	}

	var entry RuntimeEntry
	if err := json.Unmarshal(res.Entry, &entry); err != nil {
		t.Fatalf("unmarshal entry: %v", err)
	}
	if entry.Kind != "command" || !slices.Equal(entry.Command, []string{tmuxScript, "attach-session", "-t", sessionName}) {
		t.Fatalf("unexpected tmux RuntimeEntry: %+v", entry)
	}

	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec.NativeSessionID != 1 || rec.NativeBlockID != 1 {
		t.Fatalf("expected $0/%%0 mapped to +1 (1, 1) in journal, got %+v", rec)
	}

	// Idempotent replay and request_status must both settle as created.
	replayRes, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil || replayRes.Status != RuntimeStatusCreated || replayRes.SessionRef != wantRef {
		t.Fatalf("idempotent replay failed: res=%+v err=%v", replayRes, err)
	}
	statRes, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDTmuxLocal,
		RequestID: req.RequestID,
	})
	if err != nil || statRes.Status != RuntimeStatusCreated || statRes.SessionRef != wantRef {
		t.Fatalf("request_status failed: res=%+v err=%v", statRes, err)
	}
	if len(readInvocations(t, logPath)) == 0 {
		t.Errorf("expected tmux invocations to be logged")
	}
}

func TestCodexOnTmuxLocalDeliversViaLoadAndPasteBuffer(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	home := t.TempDir()
	t.Setenv("HOME", home)
	logPath := enableInvocationLog(t)
	bufFile := filepath.Join(t.TempDir(), "pasted.txt")
	t.Setenv("FAKE_TMUX_BUFFER_FILE", bufFile)

	restoreTimeout := shortenCodexTimeouts(t, 2*time.Second, time.Second)
	defer restoreTimeout()

	req := codexTestRequest(home, "Run codex verification")
	req.Runtime = RuntimeIDTmuxLocal

	counter := filepath.Join(t.TempDir(), "capture.counter")
	captureBody := "\tc=$(cat " + shellQuote(counter) + " 2>/dev/null || echo 0); c=$((c+1)); echo $c > " + shellQuote(counter) + "\n" +
		"\tif [ \"$c\" -le 1 ]; then echo 'starting codex'; else echo '› " + codexInputProbe(composeOperatorMessage(req)) + "'; echo '? for shortcuts'; fi\n"

	tmuxScript := writeFakeTmux(t, fakeTmuxOptions{
		SessionID:   "$2",
		PaneID:      "%5",
		Workspace:   req.Workspace,
		CaptureBody: captureBody,
	})
	provider, _, _ := newTestProvider(t, withLocalTmux(tmuxScript, "/fake/bin/agy", nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleCreateSession error: %v", err)
	}
	if res.Status != RuntimeStatusCreated || res.Error != "" {
		t.Fatalf("expected clean created codex-on-tmux result, got %+v", res)
	}
	pasted, err := os.ReadFile(bufFile)
	if err != nil {
		t.Fatalf("read tmux load-buffer payload: %v", err)
	}
	if !strings.Contains(string(pasted), "Run codex verification") {
		t.Errorf("load-buffer payload missing instruction: %q", string(pasted))
	}

	var sawPaste, sawEnter bool
	for _, inv := range readInvocations(t, logPath) {
		if len(inv) > 0 && inv[0] == "paste-buffer" && slices.Contains(inv, "%5") {
			sawPaste = true
		}
		if len(inv) > 0 && inv[0] == "send-keys" && slices.Contains(inv, "%5") && slices.Contains(inv, "Enter") {
			sawEnter = true
		}
	}
	if !sawPaste || !sawEnter {
		t.Errorf("expected paste-buffer and send-keys Enter targeting %%5 (sawPaste=%v sawEnter=%v)", sawPaste, sawEnter)
	}
}

func TestTmuxLocalRealSmoke(t *testing.T) {
	widenProbeTimeouts(t, 15*time.Second)
	tmuxPath, err := exec.LookPath("tmux")
	if err != nil {
		t.Skip("tmux not installed on PATH")
	}

	home := t.TempDir()
	t.Setenv("HOME", home)
	ws := filepath.Join(home, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatalf("mkdir workspace: %v", err)
	}

	argvFile := filepath.Join(home, "agy.argv")
	argvTmp := argvFile + ".tmp"
	envFile := filepath.Join(home, "agy.env")
	envTmp := envFile + ".tmp"
	fakeAgy := writeScript(t, home, "fake-agy", fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %s && mv %s %s
env > %s && mv %s %s
sleep 15
`, shellQuote(argvTmp), shellQuote(argvTmp), shellQuote(argvFile),
		shellQuote(envTmp), shellQuote(envTmp), shellQuote(envFile)))

	// Simulate an outer agy session in the runtime process environment so we prove
	// launch.sh unsets it before exec'ing the spawned agy.
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "outer-conv-id")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9999")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "outer-csrf")

	req := agyTestRequest(RuntimeIDTmuxLocal, home, "Audit auth flow", "--amg-swarm", "--model", "pro")
	req.RequestID = fmt.Sprintf("rtreq_smoke_%d", time.Now().UnixNano()%1000000)
	req.Workspace = ws
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("session name: %v", err)
	}
	t.Cleanup(func() {
		_ = exec.Command(tmuxPath, "kill-session", "-t", sessionName).Run()
	})

	provider, _, _ := newTestProvider(t, withLocalTmux(tmuxPath, fakeAgy, nil))
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("HandleCreateSession error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created from real tmux, got %q (%s)", res.Status, res.Error)
	}

	statRes, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDTmuxLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("HandleRequestStatus error: %v", err)
	}
	if statRes.Status != RuntimeStatusCreated {
		t.Fatalf("expected created from HandleRequestStatus, got %+v", statRes)
	}

	awaitFile(t, envFile, 3*time.Second)
	envBytes, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatalf("read agy.env: %v", err)
	}
	envText := string(envBytes)
	if !strings.Contains(envText, "AMG_TRIGGER_ID=trg_agy_1") {
		t.Errorf("spawned agy missing AMG_TRIGGER_ID:\n%s", envText)
	}
	if strings.Contains(envText, "ANTIGRAVITY_CONVERSATION_ID=") {
		t.Errorf("spawned agy leaked outer ANTIGRAVITY_CONVERSATION_ID:\n%s", envText)
	}

	argvBytes, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatalf("read agy.argv: %v", err)
	}
	argvText := string(argvBytes)
	if !strings.Contains(argvText, "--model\npro\n-i\n/swarm Audit auth flow") {
		t.Errorf("unexpected spawned agy argv:\n%q", argvText)
	}
}
