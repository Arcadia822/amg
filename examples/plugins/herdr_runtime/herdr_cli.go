package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var safeShellRegex = regexp.MustCompile(`^[a-zA-Z0-9_\-\./=:]+$`)

// shellQuote returns a single-quoted POSIX shell word for arbitrary content.
func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	if safeShellRegex.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// HerdrClient executes the native Herdr CLI locally or on remote SSH hosts.
type HerdrClient struct {
	mu         sync.Mutex
	remoteHome map[string]string
}

func NewHerdrClient() *HerdrClient {
	return &HerdrClient{remoteHome: map[string]string{}}
}

// buildArgs returns the argv for one Herdr invocation scoped to sessionName.
func buildArgs(sessionName string, rest ...string) []string {
	args := make([]string, 0, len(rest)+2)
	args = append(args, "--session", sessionName)
	return append(args, rest...)
}

// commandWaitDelay bounds how long one owned invocation may keep its
// stdout/stderr pipe open after its direct child has exited.
//
// A descendant can outlive the child that started it and hold the pipe: on a
// remote target the SSH ProxyCommand child inherits it. Wait reads that pipe
// until EOF, which such an orphan never delivers, so without this bound a
// finished command still blocks its caller.
// The group kill is what normally closes this pipe; the delay is the bound that
// guarantees it even if a descendant escaped the group it was started in.
const commandWaitDelay = 250 * time.Millisecond

// slowCommandLogThreshold gates phased shutdown/latency diagnostics on stderr so
// healthy fast invocations stay quiet while slow or timed-out commands report
// where time went (without changing any timeout budget or signal semantics).
const slowCommandLogThreshold = time.Second

type commandOutputTracker struct {
	buf       bytes.Buffer
	lastWrite *atomic.Int64
}

func (w *commandOutputTracker) Write(p []byte) (int, error) {
	if w.lastWrite != nil {
		w.lastWrite.Store(time.Now().UnixNano())
	}
	return w.buf.Write(p)
}

type commandPhaseTracker struct {
	start       time.Time
	cancelStart atomic.Int64
	cancelEnd   atomic.Int64
	canceled    atomic.Bool
	lastOutput  atomic.Int64
}

func newCommandPhaseTracker(cmd *exec.Cmd) *commandPhaseTracker {
	tracker := &commandPhaseTracker{start: time.Now()}
	origCancel := cmd.Cancel
	if origCancel != nil {
		cmd.Cancel = func() error {
			tracker.canceled.Store(true)
			tracker.cancelStart.CompareAndSwap(0, time.Now().UnixNano())
			err := origCancel()
			tracker.cancelEnd.CompareAndSwap(0, time.Now().UnixNano())
			return err
		}
	}
	return tracker
}

func (t *commandPhaseTracker) reportIfSlow(label string, target TargetConfig, ctxErr, runErr error) {
	done := time.Now()
	total := done.Sub(t.start)
	waitDelayHit := errors.Is(runErr, exec.ErrWaitDelay)
	canceled := t.canceled.Load() || ctxErr != nil
	if total < slowCommandLogThreshold && !waitDelayHit && !canceled {
		return
	}

	termSentMs := int64(-1)
	waitExitMs := total.Milliseconds()
	if ns := t.cancelStart.Load(); ns > 0 {
		termSentMs = time.Unix(0, ns).Sub(t.start).Milliseconds()
		if endNS := t.cancelEnd.Load(); endNS > 0 {
			waitExitMs = done.Sub(time.Unix(0, endNS)).Milliseconds()
		} else {
			waitExitMs = done.Sub(time.Unix(0, ns)).Milliseconds()
		}
	}
	pipeDrainMs := int64(-1)
	if waitDelayHit {
		pipeDrainMs = commandWaitDelay.Milliseconds()
	} else if endNS := t.cancelEnd.Load(); endNS > 0 {
		if outNS := t.lastOutput.Load(); outNS >= endNS {
			pipeDrainMs = time.Unix(0, outNS).Sub(time.Unix(0, endNS)).Milliseconds()
		} else {
			pipeDrainMs = 0
		}
	}

	targetDesc := "local"
	if target.SSHHost != "" {
		targetDesc = "ssh:" + target.SSHHost
	}
	fmt.Fprintf(
		os.Stderr,
		"herdr_runtime: command_timing op=%s target=%s total_ms=%d term_sent_ms=%d wait_exit_ms=%d pipe_drain_ms=%d wait_delay_hit=%t canceled=%t wait_delay_budget_ms=%d err=%v\n",
		label,
		targetDesc,
		total.Milliseconds(),
		termSentMs,
		waitExitMs,
		pipeDrainMs,
		waitDelayHit,
		canceled,
		commandWaitDelay.Milliseconds(),
		runErr,
	)
}

// newOwnedCommand prepares one ephemeral native CLI invocation.
//
// Every command this client runs is a short-lived caller of the Herdr server:
// the server, its panes and its harness agents are owned by Herdr itself and
// are never signalled from here. Owning the invocation as a process group is
// what makes cancellation complete, and the wait delay is what keeps a
// descendant that holds the pipe from outliving the cancel.
func newOwnedCommand(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	ownProcessGroup(cmd)
	cmd.WaitDelay = commandWaitDelay
	return cmd
}

// runCommand executes a Herdr command locally, or over SSH on a remote target.
// A remote command line is assembled with every element shell-quoted and passed
// as one argument to the remote shell, so no target-supplied value can inject.
func (c *HerdrClient) runCommand(ctx context.Context, target TargetConfig, args []string) ([]byte, error) {
	var cmd *exec.Cmd
	if target.SSHHost == "" {
		cmd = newOwnedCommand(ctx, target.HerdrPath, args...)
	} else {
		parts := make([]string, 0, len(args)+1)
		parts = append(parts, shellQuote(target.HerdrPath))
		for _, arg := range args {
			parts = append(parts, shellQuote(arg))
		}
		sshArgs := []string{
			"-o", "BatchMode=yes",
			"-o", "ConnectTimeout=5",
			"--", target.SSHHost,
			strings.Join(parts, " "),
		}
		cmd = newOwnedCommand(ctx, "ssh", sshArgs...)
	}

	stdout := commandOutputTracker{}
	stderr := commandOutputTracker{}
	tracker := newCommandPhaseTracker(cmd)
	stdout.lastWrite = &tracker.lastOutput
	stderr.lastWrite = &tracker.lastOutput
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	op := "herdr"
	if len(args) > 0 {
		op = strings.Join(args[:min(len(args), 3)], "_")
	}
	tracker.reportIfSlow(op, target, ctx.Err(), err)
	if err != nil {
		errOutput := strings.TrimSpace(stderr.buf.String())
		if errOutput == "" {
			errOutput = strings.TrimSpace(stdout.buf.String())
		}
		// When the context ended, that is the cause worth reporting: the process
		// was stopped by this call, not by anything the target said. Otherwise the
		// caller only sees the signal that ended the cancellation.
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errOutput == "" {
				return stdout.buf.Bytes(), fmt.Errorf("%w (%v)", ctxErr, err)
			}
			return stdout.buf.Bytes(), fmt.Errorf("%w (%v): %s", ctxErr, err, errOutput)
		}
		if errOutput == "" {
			// A failed exec carries no target output, so the cause alone stays
			// readable.
			return stdout.buf.Bytes(), fmt.Errorf("command failed: %w", err)
		}
		return stdout.buf.Bytes(), fmt.Errorf("command failed (%w): %s", err, errOutput)
	}
	return stdout.buf.Bytes(), nil
}

// runRemoteShell executes one complete, pre-quoted shell command on a remote host.
func (c *HerdrClient) runRemoteShell(ctx context.Context, target TargetConfig, command string) ([]byte, error) {
	if target.SSHHost == "" {
		return newOwnedCommand(ctx, "/bin/sh", "-c", command).Output()
	}
	sshArgs := []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=5",
		"--", target.SSHHost,
		command,
	}
	cmd := newOwnedCommand(ctx, "ssh", sshArgs...)
	tracker := newCommandPhaseTracker(cmd)
	stdout := commandOutputTracker{lastWrite: &tracker.lastOutput}
	stderr := commandOutputTracker{lastWrite: &tracker.lastOutput}
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		tracker.reportIfSlow("remote_shell", target, ctx.Err(), err)
		trimmed := strings.TrimSpace(stderr.buf.String())
		if trimmed == "" {
			return stdout.buf.Bytes(), fmt.Errorf("remote command failed: %w", err)
		}
		return stdout.buf.Bytes(), fmt.Errorf("remote command failed (%w): %s", err, trimmed)
	}
	tracker.reportIfSlow("remote_shell", target, ctx.Err(), nil)
	return stdout.buf.Bytes(), nil
}

// remoteHomeDir resolves and caches the absolute home directory of a remote target,
// so no literal "~" ever has to travel as an executable argument.
func (c *HerdrClient) remoteHomeDir(ctx context.Context, target TargetConfig) (string, error) {
	if target.SSHHost == "" {
		return os.Getenv("HOME"), nil
	}
	c.mu.Lock()
	if home, ok := c.remoteHome[target.SSHHost]; ok && home != "" {
		c.mu.Unlock()
		return home, nil
	}
	c.mu.Unlock()

	out, err := c.runRemoteShell(ctx, target, `printf '%s' "$HOME"`)
	if err != nil {
		return "", err
	}
	home := strings.TrimSpace(string(out))
	if home == "" || !strings.HasPrefix(home, "/") {
		return "", fmt.Errorf("remote host %q did not report an absolute home directory (got %q)", target.SSHHost, home)
	}

	c.mu.Lock()
	c.remoteHome[target.SSHHost] = home
	c.mu.Unlock()
	return home, nil
}

// parseJSONObject tolerates surrounding whitespace/newlines around the CLI's JSON body.
func parseJSONObject(out []byte, into any) error {
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return fmt.Errorf("empty output")
	}
	return json.Unmarshal([]byte(trimmed), into)
}

type statusServerResponse struct {
	Status  string `json:"status"`
	Running bool   `json:"running"`
	Version string `json:"version"`
	Session string `json:"session"`
	Socket  string `json:"socket"`
}

// CheckStatus probes the native Herdr server status for the configured session.
func (c *HerdrClient) CheckStatus(ctx context.Context, target TargetConfig, sessionName string) (bool, string, string, error) {
	out, err := c.runCommand(ctx, target, buildArgs(sessionName, "status", "server", "--json"))
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return false, "unreachable", fmt.Sprintf("status probe timed out: %v", err), nil
		}
		return false, "unreachable", fmt.Sprintf("status probe failed: %v", err), nil
	}

	var resp statusServerResponse
	if err := parseJSONObject(out, &resp); err != nil {
		return false, "invalid_response", fmt.Sprintf("status probe returned unparsable JSON: %v", err), nil
	}

	if resp.Running {
		return true, "running", fmt.Sprintf("herdr %s running in session %q", resp.Version, sessionName), nil
	}
	return false, resp.Status, fmt.Sprintf("herdr server for session %q is not running (status %q)", sessionName, resp.Status), nil
}

type workspaceCreateResponse struct {
	Result struct {
		RootPane struct {
			PaneID string `json:"pane_id"`
		} `json:"root_pane"`
		Pane struct {
			PaneID string `json:"pane_id"`
		} `json:"pane"`
	} `json:"result"`
}

// CreateWorkspace creates a background workspace and returns its root pane id.
func (c *HerdrClient) CreateWorkspace(ctx context.Context, target TargetConfig, sessionName, workspacePath, label string, envVars map[string]string) (string, error) {
	workspacePath, err := c.resolveWorkspacePath(ctx, target, workspacePath)
	if err != nil {
		return "", err
	}
	if err := c.ensureDir(ctx, target, workspacePath); err != nil {
		return "", fmt.Errorf("failed to ensure workspace directory %q: %w", workspacePath, err)
	}

	args := buildArgs(sessionName, "workspace", "create", "--no-focus", "--cwd", workspacePath, "--label", label)
	for k, v := range envVars {
		args = append(args, "--env", fmt.Sprintf("%s=%s", k, v))
	}

	out, err := c.runCommand(ctx, target, args)
	if err != nil {
		return "", fmt.Errorf("workspace create failed: %w", err)
	}

	var resp workspaceCreateResponse
	if err := parseJSONObject(out, &resp); err != nil {
		return "", fmt.Errorf("workspace create returned unparsable JSON: %v", err)
	}

	paneID := resp.Result.RootPane.PaneID
	if paneID == "" {
		paneID = resp.Result.Pane.PaneID
	}
	if paneID == "" {
		return "", fmt.Errorf("workspace create response carried no root pane id")
	}
	return paneID, nil
}

// resolveWorkspacePath turns a "~" or "~/" prefixed path into an absolute path on
// the target, because a literal "~" is never expanded when it travels as argv.
func (c *HerdrClient) resolveWorkspacePath(ctx context.Context, target TargetConfig, workspacePath string) (string, error) {
	if !strings.HasPrefix(workspacePath, "~") {
		return workspacePath, nil
	}
	home, err := c.remoteHomeDir(ctx, target)
	if err != nil {
		return "", err
	}
	if home == "" {
		return "", fmt.Errorf("cannot expand %q: home directory is unknown", workspacePath)
	}
	hostPath := strings.TrimPrefix(workspacePath, "~")
	hostPath = strings.TrimPrefix(hostPath, "/")
	if hostPath == "" {
		return home, nil
	}
	return path.Join(home, hostPath), nil
}

// StartAgent launches an interactive agent in an existing pane with the given
// argv tail, which travels after the outer `--` that ends Herdr's own options.
//
// The caller owns the tail, because its order is a native contract: the extension
// and the arguments the frozen snapshot requires come first, then this run's
// configuration overlay so that it wins over any global or project configuration,
// and last this run's initial input as a single file argument. The tail carries no
// separator of its own: the native CLI reads its file arguments itself, and a
// second `--` inside the tail would push that file argument through as literal
// message text instead of reading it.
func (c *HerdrClient) StartAgent(ctx context.Context, target TargetConfig, sessionName, agentName, kind, paneID string, tail []string) error {
	args := buildArgs(sessionName, "agent", "start", agentName, "--kind", kind, "--pane", paneID, "--timeout", "30000")
	if len(tail) > 0 {
		args = append(args, "--")
		args = append(args, tail...)
	}
	if _, err := c.runCommand(ctx, target, args); err != nil {
		return fmt.Errorf("agent start failed: %w", err)
	}
	return nil
}

type cliErrorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// GetAgent reports whether a named native agent exists.
// exists=true  => observed present.
// exists=false, err=nil => observed absent (agent_not_found).
// err != nil => inconclusive; the caller must not treat it as absence.
func (c *HerdrClient) GetAgent(ctx context.Context, target TargetConfig, sessionName, agentName string) (bool, error) {
	out, err := c.runCommand(ctx, target, buildArgs(sessionName, "agent", "get", agentName))
	if err == nil {
		return true, nil
	}

	var body cliErrorBody
	if parseErr := parseJSONObject(out, &body); parseErr == nil && body.Error.Code != "" {
		if body.Error.Code == "agent_not_found" {
			return false, nil
		}
		return false, fmt.Errorf("native agent lookup failed: %s: %s", body.Error.Code, body.Error.Message)
	}
	return false, fmt.Errorf("native agent lookup inconclusive: %w", err)
}

// ensureDir creates the workspace directory on the target.
func (c *HerdrClient) ensureDir(ctx context.Context, target TargetConfig, dir string) error {
	if target.SSHHost == "" {
		return os.MkdirAll(dir, 0755)
	}
	command := "mkdir -p -- " + shellQuote(dir)
	if _, err := c.runRemoteShell(ctx, target, command); err != nil {
		return err
	}
	return nil
}

// DeployExtension writes this run's complete extension bundle into the owned,
// session-scoped directory on the target: the entrypoint and every shared module
// it imports, at the relative paths it imports them by.
//
// It returns the absolute path of the entrypoint (omp/index.ts). An incomplete
// bundle is refused before anything is written, so no partial tree is ever left
// behind for a Harness to load.
func (c *HerdrClient) DeployExtension(ctx context.Context, target TargetConfig, sessionName string, bundle ExtensionBundle) (string, error) {
	if err := bundle.validate(); err != nil {
		return "", err
	}

	// The deploy order is fixed and the entrypoint is last, so the Harness never
	// finds an entrypoint whose dependencies are not there yet.
	entrypoint := ""
	for _, file := range bundle.files() {
		deployed, err := c.deployOwnedFile(ctx, target, sessionName, file.Path, 0o644, file.Content)
		if err != nil {
			return "", fmt.Errorf("failed to deploy extension file %s: %w", file.Path, err)
		}
		if file.Path == extensionEntrypointPath {
			entrypoint = deployed
		}
	}
	return entrypoint, nil
}

// DeployConfigOverlay writes this run's private configuration overlay beside the
// deployed extension and returns its absolute path.
//
// The overlay is what gives one run a fresh session without touching any global or
// project configuration: it travels on the start command line, so it can only
// affect the session this provider is creating.
func (c *HerdrClient) DeployConfigOverlay(ctx context.Context, target TargetConfig, sessionName string, overlay []byte) (string, error) {
	return c.deployOwnedFile(ctx, target, sessionName, "amg-session.yaml", 0o644, overlay)
}

// DeployInitialInput writes this run's initial input as one private file beside
// the deployed extension and returns its absolute path.
//
// The native CLI reads the file itself, so the instruction never has to survive a
// shell command line, and the name is derived from the agent's own unique name so a
// later run can neither read nor overwrite another run's input.
func (c *HerdrClient) DeployInitialInput(ctx context.Context, target TargetConfig, sessionName, agentName string, input []byte) (string, error) {
	return c.deployOwnedFile(ctx, target, sessionName, agentName+".initial-input.md", 0o600, input)
}

// deployOwnedFile writes one file into the provider-owned, session-scoped
// directory on the target, with the given permission bits, and returns the absolute
// path it wrote. Nothing outside that directory is ever written, and local and
// remote targets resolve the same shape:
// <home>/.amg/extensions/herdr_runtime/<session>/<name>.
func (c *HerdrClient) deployOwnedFile(ctx context.Context, target TargetConfig, sessionName, name string, mode os.FileMode, content []byte) (string, error) {
	if strings.Contains(name, "..") {
		return "", fmt.Errorf("deployOwnedFile path %q must not contain '..'", name)
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || path.IsAbs(clean) {
		return "", fmt.Errorf("deployOwnedFile path %q is invalid or escapes session directory", name)
	}

	home := os.Getenv("HOME")
	if target.SSHHost != "" {
		resolvedHome, err := c.remoteHomeDir(ctx, target)
		if err != nil {
			return "", err
		}
		home = resolvedHome
	}
	if home == "" {
		return "", fmt.Errorf("home directory is unknown; cannot place %s", name)
	}

	base := target.RemoteExtensionDir
	if base == "" {
		base = ".amg/extensions/herdr_runtime"
	}
	dir := path.Join(home, base, sessionName)
	file := path.Join(dir, clean)
	if !strings.HasPrefix(file, dir+"/") {
		return "", fmt.Errorf("deployOwnedFile path %q escapes session directory %q", name, dir)
	}
	if err := c.ensureDir(ctx, target, path.Dir(file)); err != nil {
		return "", err
	}

	if target.SSHHost == "" {
		if err := os.WriteFile(file, content, mode); err != nil {
			return "", err
		}
		return file, nil
	}

	writeCommand := "cat > " + shellQuote(file)
	if mode == 0o600 {
		// The remote shell applies this umask to the file the redirect creates, so
		// one run's private input is never world readable on the target.
		writeCommand = "umask 077 && " + writeCommand
	}
	sshArgs := []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=5",
		"--", target.SSHHost,
		writeCommand,
	}
	cmd := newOwnedCommand(ctx, "ssh", sshArgs...)
	cmd.Stdin = bytes.NewReader(content)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("remote %s deploy failed (%w): %s", name, err, strings.TrimSpace(stderr.String()))
	}
	return file, nil
}
