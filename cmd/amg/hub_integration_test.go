package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// hubIntegrationTimeout bounds every CLI process of the dual-process test. A
// remote gateway that stops answering fails the step instead of hanging the
// suite.
const hubIntegrationTimeout = 30 * time.Second

// buildAMGCLI builds the real CLI binary. The integration test drives processes,
// not in-process helpers: the claim under test is that one process's Hub answers
// another process's client over HTTP.
func buildAMGCLI(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "amg")
	ctx, cancel := context.WithTimeout(context.Background(), 2*hubIntegrationTimeout)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-o", bin, ".")
	build.Dir = wd
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build amg: %v\n%s", err, out)
	}
	return bin
}

// hubProcess is one real `amg serve --mode hub` child. Its stderr is scanned for
// the listening line so the client waits for an actual URL instead of sleeping.
type hubProcess struct {
	cmd     *exec.Cmd
	url     string
	mu      sync.Mutex
	lines   []string
	scanWG  sync.WaitGroup
	lineCh  chan string
	waitErr chan error
}

func startHub(t *testing.T, bin, dataDir, webDir string, args ...string) *hubProcess {
	t.Helper()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	cmd := exec.Command(bin, append([]string{"serve", "--mode", "hub", "--listen", "127.0.0.1:0",
		"--data-dir", dataDir, "--web-dir", webDir}, args...)...)
	cmd.Stdout = pw
	cmd.Stderr = pw
	if err := cmd.Start(); err != nil {
		pw.Close()
		pr.Close()
		t.Fatalf("start hub: %v", err)
	}
	pw.Close()

	hub := &hubProcess{cmd: cmd, lineCh: make(chan string, 128), waitErr: make(chan error, 1)}
	hub.scanWG.Add(1)
	go func() {
		defer hub.scanWG.Done()
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			line := scanner.Text()
			hub.mu.Lock()
			hub.lines = append(hub.lines, line)
			hub.mu.Unlock()
			hub.lineCh <- line
		}
		pr.Close()
		close(hub.lineCh)
	}()
	go func() { hub.waitErr <- cmd.Wait() }()

	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-hub.waitErr:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-hub.waitErr
		}
		hub.scanWG.Wait()
	})

	deadline := time.After(hubIntegrationTimeout)
	for hub.url == "" {
		select {
		case line, ok := <-hub.lineCh:
			if !ok {
				t.Fatalf("hub exited before reporting a listen URL:\n%s", hub.stderr())
			}
			if idx := strings.Index(line, "AMG listening "); idx >= 0 {
				hub.url = strings.TrimSpace(line[idx+len("AMG listening "):])
			}
		case <-deadline:
			t.Fatalf("hub did not report a listen URL within %s:\n%s", hubIntegrationTimeout, hub.stderr())
		}
	}
	return hub
}

func (h *hubProcess) stderr() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Join(h.lines, "\n")
}

// runCLI executes the real CLI as its own process with a bounded context.
func runCLI(t *testing.T, bin, dir, url string, args ...string) (string, string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), hubIntegrationTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = dir
	env := []string{}
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "AMG_") {
			continue
		}
		env = append(env, kv)
	}
	if url != "" {
		env = append(env, "AMG_URL="+url)
	}
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("amg %s did not finish within %s", strings.Join(args, " "), hubIntegrationTimeout)
	}
	return stdout.String(), stderr.String(), err
}

func mustRunCLI(t *testing.T, bin, dir, url string, args ...string) string {
	t.Helper()
	stdout, stderr, err := runCLI(t, bin, dir, url, args...)
	if err != nil {
		t.Fatalf("amg %s failed: %v\nstderr: %s", strings.Join(args, " "), err, stderr)
	}
	return stdout
}

type appBadges struct {
	App         model.App `json:"app"`
	UnreadCount int       `json:"unread_count"`
}

func unreadFor(t *testing.T, badges []appBadges, appID string) int {
	t.Helper()
	for _, entry := range badges {
		if entry.App.ID == appID {
			return entry.UnreadCount
		}
	}
	t.Fatalf("app %q missing from amg_apps response", appID)
	return -1
}

// TestHubConnectDualProcessExistingSession is the transport proof for hub
// remote access: a Hub process and a client process exchange messages over a
// real HTTP boundary with an already registered session, the unread badge is
// observable, the read-only query does not clear the peer's badge, and ending
// the temporary peer session leaves the other session usable. No model runs and
// no subscription is created.
func TestHubConnectDualProcessExistingSession(t *testing.T) {
	if testing.Short() {
		t.Skip("dual-process hub integration takes real build and process startup")
	}
	bin := buildAMGCLI(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	repoRoot, err := filepath.Abs(filepath.Join(cwd, "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	webDir := filepath.Join(repoRoot, "web")
	if _, err := os.Stat(webDir); err != nil {
		t.Fatalf("web assets not found at %s: %v", webDir, err)
	}

	workDir := t.TempDir()
	hub := startHub(t, bin, filepath.Join(workDir, "hub-data"), webDir)
	hostPort := strings.TrimPrefix(hub.url, "http://")

	// The Hub must say it is in hub mode and warn that a loopback bind is not
	// reachable from a remote machine.
	if !strings.Contains(hub.stderr(), "mode=hub but AMG is listening on loopback") {
		t.Fatalf("hub mode on loopback must warn about unreachable remote clients:\n%s", hub.stderr())
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	remoteSession := "sess_fac36_remote_" + suffix
	peerSession := "sess_fac36_peer_" + suffix
	clientWorkspace := filepath.Join(workDir, "client-workspace")
	if err := os.MkdirAll(clientWorkspace, 0o755); err != nil {
		t.Fatalf("create client workspace: %v", err)
	}
	tokenValue := "fac36-secret-" + suffix
	tokenFile := filepath.Join(workDir, "token")
	if err := os.WriteFile(tokenFile, []byte(tokenValue), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}

	// The peer exists on the Hub side, as if the user already had a session there.
	peerReg := fmt.Sprintf(`{"id":%q,"kind":"session","title":"FAC36 peer","harness":"omp","workspace":%q}`,
		peerSession, filepath.Join(workDir, "hub-workspace"))
	mustRunCLI(t, bin, workDir, hub.url, "session", "register", "--json", peerReg)

	// Client process: connect with the host:port form (no scheme) and a private
	// token file. The report must carry the gateway identity, hub warnings and the
	// normalized URL, and must never echo the token.
	mcpConfig := filepath.Join(workDir, "amg-mcp.json")
	stdout, stderr, err := runCLI(t, bin, clientWorkspace, "", "connect",
		"--harness", "omp",
		"--session", remoteSession,
		"--workspace", clientWorkspace,
		"--url", hostPort,
		"--output", mcpConfig,
		"--token-file", tokenFile,
	)
	if err != nil {
		t.Fatalf("remote connect failed: %v\nstderr: %s", err, stderr)
	}
	if strings.Contains(stdout+stderr, tokenValue) {
		t.Fatalf("connect output leaked the token value")
	}
	var report ConnectReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("connect stdout is not a ConnectReport: %v\n%s", err, stdout)
	}
	if report.GatewayURL != hub.url {
		t.Fatalf("gateway_url = %q, want %q", report.GatewayURL, hub.url)
	}
	if report.Gateway.Mode != "hub" {
		t.Fatalf("gateway mode = %q, want hub", report.Gateway.Mode)
	}
	if !strings.Contains(report.Binding, "registered (new omp session") {
		t.Fatalf("expected a fresh registration, got %q", report.Binding)
	}
	if !strings.Contains(strings.Join(report.Warnings, "\n"), "hub mode") {
		t.Fatalf("hub mode must be reported as a warning: %v", report.Warnings)
	}
	cfgBytes, err := os.ReadFile(mcpConfig)
	if err != nil {
		t.Fatalf("read generated config: %v", err)
	}
	if strings.Contains(string(cfgBytes), tokenValue) {
		t.Fatalf("generated MCP config must reference the token file, never inline the token")
	}
	var cfg mcpConfigFile
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		t.Fatalf("decode generated config: %v", err)
	}
	if got := cfg.MCPServers["amg"].Args; len(got) < 3 || got[2] != hub.url {
		t.Fatalf("generated config must carry the normalized remote URL, got %v", got)
	}

	// A second client process reuses the already registered session read-only.
	stdout = mustRunCLI(t, bin, clientWorkspace, hub.url, "connect",
		"--harness", "omp",
		"--session", remoteSession,
		"--workspace", clientWorkspace,
		"--output", mcpConfig,
		"--token-file", tokenFile,
	)
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("second connect stdout is not a ConnectReport: %v\n%s", err, stdout)
	}
	if !strings.Contains(report.Binding, "verified (existing omp session") {
		t.Fatalf("existing session must be verified, not rewritten: %q", report.Binding)
	}

	// Named Inboxes are the only Inbox destinations: each receiving session
	// subscribes to its own Inbox with its private receiver token, and a send is
	// one-way with no synthesized reply address.
	createInbox := func(session, name string) (id, channel, tokenFile string) {
		out := mustRunCLI(t, bin, workDir, hub.url, "tool", "amg_inbox_create", "--session", session, "--json",
			fmt.Sprintf(`{"name":%q}`, name))
		var created struct {
			Inbox model.AppResource `json:"inbox"`
			Token string            `json:"token"`
		}
		if err := json.Unmarshal([]byte(out), &created); err != nil || created.Inbox.ID == "" || created.Token == "" {
			t.Fatalf("amg_inbox_create returned no usable Inbox: %v\n%s", err, out)
		}
		tokenFile = filepath.Join(workDir, "inbox-"+name+".token")
		if err := os.WriteFile(tokenFile, []byte(created.Token), 0o600); err != nil {
			t.Fatalf("write %s token file: %v", name, err)
		}
		mustRunCLI(t, bin, workDir, hub.url, "tool", "amg_subscribe", "--session", session,
			"--token-file", tokenFile, "--json",
			fmt.Sprintf(`{"app":"inbox","channel":%q,"enable-notify":true}`, created.Inbox.Channel))
		return created.Inbox.ID, created.Inbox.Channel, tokenFile
	}
	peerInbox, peerChannel, peerTokenFile := createInbox(peerSession, "hub-peer")
	remoteInbox, remoteChannel, remoteTokenFile := createInbox(remoteSession, "hub-remote")

	// Remote -> Hub message, then unread badge on the peer.
	sendJSON := fmt.Sprintf(`{"format":"amg.message.v1","target":%q,"content":"hub-ping"}`, peerInbox)
	sendOut := mustRunCLI(t, bin, clientWorkspace, hub.url, "tool", "amg_send", "--session", remoteSession, "--json", sendJSON)
	var sent map[string]any
	if err := json.Unmarshal([]byte(sendOut), &sent); err != nil {
		t.Fatalf("amg_send response is not JSON: %v\n%s", err, sendOut)
	}
	if sent["id"] == "" || sent["channel"] != peerChannel {
		t.Fatalf("amg_send must return the peer's named Inbox event, got %v", sent)
	}
	if sent["reply_to"] != "" {
		t.Fatalf("a named Inbox send must carry no reply_to, got %v", sent["reply_to"])
	}

	// A named Inbox is protected: its badge and read state are only visible to a
	// caller presenting that Inbox's own token.
	readBadges := func(session, tokenFile string) []appBadges {
		out := mustRunCLI(t, bin, clientWorkspace, hub.url, "tool", "amg_apps", "--session", session,
			"--token-file", tokenFile, "--json", "{}")
		var badges []appBadges
		if err := json.Unmarshal([]byte(out), &badges); err != nil {
			t.Fatalf("amg_apps response is not JSON: %v\n%s", err, out)
		}
		return badges
	}
	if unread := unreadFor(t, readBadges(peerSession, peerTokenFile), "inbox"); unread != 1 {
		t.Fatalf("peer unread = %d, want 1 after the remote send", unread)
	}
	if unread := unreadFor(t, readBadges(remoteSession, remoteTokenFile), "inbox"); unread != 0 {
		t.Fatalf("sender unread = %d, want 0", unread)
	}
	// Read-only observation by the peer must not clear the sender's view or the
	// peer's own badge.
	readBadges(peerSession, peerTokenFile)
	if unread := unreadFor(t, readBadges(peerSession, peerTokenFile), "inbox"); unread != 1 {
		t.Fatalf("read-only amg_apps changed the peer badge to %d", unread)
	}

	// Hub -> remote reply over the same boundary.
	replyJSON := fmt.Sprintf(`{"format":"amg.message.v1","target":%q,"content":"hub-pong"}`, remoteInbox)
	replyOut := mustRunCLI(t, bin, workDir, hub.url, "tool", "amg_send", "--session", peerSession, "--json", replyJSON)
	var replied map[string]any
	if err := json.Unmarshal([]byte(replyOut), &replied); err != nil || replied["channel"] != remoteChannel {
		t.Fatalf("the Hub reply must land on the remote named Inbox %q: %v, %v", remoteChannel, replied, err)
	}
	if unread := unreadFor(t, readBadges(remoteSession, remoteTokenFile), "inbox"); unread != 1 {
		t.Fatalf("remote unread = %d, want 1 after the hub reply", unread)
	}

	// Ending the temporary peer session must not disturb the remote session or
	// its ability to read the Hub.
	mustRunCLI(t, bin, workDir, hub.url, "session", "end", peerSession)
	if unread := unreadFor(t, readBadges(remoteSession, remoteTokenFile), "inbox"); unread != 1 {
		t.Fatalf("remote session must keep working after the peer ended, unread = %d", unread)
	}
}
