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
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

var safeShellRegex = regexp.MustCompile(`^[a-zA-Z0-9_\-\./=:@+]+$`)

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

// TernClient executes the native Tern CLI locally or on a remote SSH target.
//
// Every invocation is short-lived and read-only or a single dispatched
// mutation. The Tern daemon, its sessions and the Harness inside them are owned
// by Tern itself and are never signalled from here.
type TernClient struct {
	mu         sync.Mutex
	remoteHome map[string]string
}

func NewTernClient() *TernClient {
	return &TernClient{remoteHome: map[string]string{}}
}

// commandWaitDelay bounds how long one owned invocation may keep its
// stdout/stderr pipe open after its direct child has exited.
//
// A descendant can outlive the child that started it and hold the pipe: on a
// remote target the SSH ProxyCommand child inherits it. Wait reads that pipe
// until EOF, which such an orphan never delivers, so without this bound a
// finished command still blocks its caller.
const commandWaitDelay = 250 * time.Millisecond

// newOwnedCommand prepares one ephemeral native CLI invocation.
//
// Owning the invocation as a process group is what makes cancellation complete,
// and the wait delay is what keeps a descendant that holds the pipe from
// outliving the cancel.
func newOwnedCommand(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	ownProcessGroup(cmd)
	cmd.WaitDelay = commandWaitDelay
	return cmd
}

// sshInvocation builds the ssh argv for one complete, pre-quoted remote command
// line. `--` ends ssh's own options so a configured target value can never be
// read as one.
func sshInvocation(target TargetConfig, command string) []string {
	return []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=5",
		"--", target.SSHHost,
		command,
	}
}

// runTern runs the native CLI with the given argv, locally or over SSH.
//
// A remote command line is assembled with every element shell-quoted and passed
// as one argument to the remote shell, so no value this provider carries can
// inject into it.
func (c *TernClient) runTern(ctx context.Context, target TargetConfig, args []string) ([]byte, error) {
	if target.SSHHost == "" {
		return runOwned(ctx, newOwnedCommand(ctx, target.TernPath, args...))
	}

	parts := make([]string, 0, len(args)+1)
	parts = append(parts, shellQuote(target.TernPath))
	for _, arg := range args {
		parts = append(parts, shellQuote(arg))
	}
	return runOwned(ctx, newOwnedCommand(ctx, "ssh", sshInvocation(target, strings.Join(parts, " "))...))
}

// runShell runs one complete, pre-quoted shell command on the target.
func (c *TernClient) runShell(ctx context.Context, target TargetConfig, command string) ([]byte, error) {
	if target.SSHHost == "" {
		return runOwned(ctx, newOwnedCommand(ctx, "/bin/sh", "-c", command))
	}
	return runOwned(ctx, newOwnedCommand(ctx, "ssh", sshInvocation(target, command)...))
}

// runOwned runs one prepared invocation and reports its output with the cause
// that actually ended it.
func runOwned(ctx context.Context, cmd *exec.Cmd) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		errOutput := strings.TrimSpace(stderr.String())
		if errOutput == "" {
			errOutput = strings.TrimSpace(stdout.String())
		}
		// When the context ended, that is the cause worth reporting: the process
		// was stopped by this call, not by anything the target said.
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errOutput == "" {
				return stdout.Bytes(), fmt.Errorf("%w (%v)", ctxErr, err)
			}
			return stdout.Bytes(), fmt.Errorf("%w (%v): %s", ctxErr, err, errOutput)
		}
		if errOutput == "" {
			return stdout.Bytes(), fmt.Errorf("command failed: %w", err)
		}
		return stdout.Bytes(), fmt.Errorf("command failed (%w): %s", err, errOutput)
	}
	return stdout.Bytes(), nil
}

// remoteHomeDir resolves and caches the absolute home directory of a remote
// target, so no literal "~" ever has to travel as an executable argument.
func (c *TernClient) remoteHomeDir(ctx context.Context, target TargetConfig) (string, error) {
	if target.SSHHost == "" {
		return os.Getenv("HOME"), nil
	}
	c.mu.Lock()
	if home, ok := c.remoteHome[target.SSHHost]; ok && home != "" {
		c.mu.Unlock()
		return home, nil
	}
	c.mu.Unlock()

	out, err := c.runShell(ctx, target, `printf '%s' "$HOME"`)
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

// firstJSONObject returns the first complete JSON object in out.
//
// The native CLI's own diagnostics may share stdout with the document it was
// asked to print, so the object is located by structure rather than by assuming
// the whole body is JSON.
func firstJSONObject(out []byte) ([]byte, bool) {
	start := bytes.IndexByte(out, '{')
	if start < 0 {
		return nil, false
	}

	depth := 0
	inString := false
	escaped := false
	for i := start; i < len(out); i++ {
		ch := out[i]
		if inString {
			switch {
			case escaped:
				escaped = false
			case ch == '\\':
				escaped = true
			case ch == '"':
				inString = false
			}
			continue
		}
		switch ch {
		case '"':
			inString = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return out[start : i+1], true
			}
		}
	}
	return nil, false
}

// decodeJSONObject decodes the first JSON object in out into v.
func decodeJSONObject(out []byte, v any) error {
	body, ok := firstJSONObject(out)
	if !ok {
		return fmt.Errorf("no JSON object in the CLI output")
	}
	return json.Unmarshal(body, v)
}

// statusProbeCommand is the read-only probe run on a target: the CLI must answer
// its version, and the session daemon must answer a session listing. A binary
// that merely exists is not an online target.
func statusProbeCommand(ternPath string) string {
	quoted := shellQuote(ternPath)
	return quoted + " --version && " + quoted + " ls --json >/dev/null"
}

// CheckStatus probes one target. Online reflects a reachable native CLI whose
// daemon answers, never the existence of a plugin process.
func (c *TernClient) CheckStatus(ctx context.Context, target TargetConfig) (bool, string, string) {
	if target.isTmux() {
		return c.checkTmuxStatus(ctx, target)
	}
	if strings.TrimSpace(target.TernPath) == "" {
		return false, "unreachable", "tern binary not configured"
	}
	out, err := c.runShell(ctx, target, statusProbeCommand(target.TernPath))
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return false, "unreachable", fmt.Sprintf("status probe timed out: %v", err)
		}
		return false, "unreachable", fmt.Sprintf("status probe failed: %v", err)
	}

	version := firstLine(out)
	if version == "" {
		version = "tern"
	}
	return true, "running", fmt.Sprintf("%s answered; the session daemon lists sessions", version)
}

func firstLine(out []byte) string {
	text := strings.TrimSpace(string(out))
	if idx := strings.IndexByte(text, '\n'); idx >= 0 {
		text = text[:idx]
	}
	if len(text) > 120 {
		text = text[:120]
	}
	return strings.TrimSpace(text)
}

// nativeBlock is one block of a session, with what Tern reports about the
// program running in it.
type nativeBlock struct {
	ID int64
	// Evidence is the block's command line as Tern reports it.
	Evidence string
}

// nativeSession is what the native CLI reported about one session, as JSON.
//
// It carries no derived or predicted value: the ids below are the ones Tern
// assigned, and Found only says whether the session was in the listing at the
// moment it was read. Every block of every tab is kept, so a recorded block is
// looked up among them rather than assumed to be the first one.
type nativeSession struct {
	Found  bool
	ID     int64
	Blocks []nativeBlock
	// BlockID is the block a caller settled on: the recorded or created one, or
	// the session's first block when no id is known yet.
	BlockID int64
}

// firstBlockID is the session's first listed block, if it has one.
func (s nativeSession) firstBlockID() int64 {
	if len(s.Blocks) == 0 {
		return 0
	}
	return s.Blocks[0].ID
}

// hasBlock reports whether the session lists that block at all.
func (s nativeSession) hasBlock(blockID int64) bool {
	for _, block := range s.Blocks {
		if block.ID == blockID {
			return true
		}
	}
	return false
}

// evidenceFor is the command line Tern reports for one block of this session.
func (s nativeSession) evidenceFor(blockID int64) string {
	for _, block := range s.Blocks {
		if block.ID == blockID {
			return block.Evidence
		}
	}
	return ""
}

// findBlockBySignature returns the block id inside this session whose command
// line contains the given per-request launch material signature, or 0 if none.
func (s nativeSession) findBlockBySignature(signature string) int64 {
	if signature == "" {
		return 0
	}
	for _, block := range s.Blocks {
		if strings.Contains(block.Evidence, signature) {
			return block.ID
		}
	}
	return 0
}

// sessionListResponse is the document `tern ls --json` prints.
type sessionListResponse struct {
	Sessions []struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
		Tabs []struct {
			Blocks []struct {
				ID      int64    `json:"id"`
				Program string   `json:"program"`
				Args    []string `json:"args"`
				Command string   `json:"command"`
			} `json:"blocks"`
		} `json:"tabs"`
	} `json:"sessions"`
}

// inspectResponse is the document `tern inspect --json` prints. `inspect` takes
// no target argument: its tree is filtered here by the native ids it reports.
type inspectResponse struct {
	Panes []struct {
		ID     int64  `json:"pane"`
		CWD    string `json:"cwd"`
		Exited *int   `json:"exited"`
	} `json:"panes"`
}

// FindSession reads the target's session listing and returns the session whose
// name matches.
//
// Found=false with err=nil means the listing was read and did not contain that
// name; it is a fact about this moment, never proof that no such session was
// ever created. A non-nil error means the listing could not be read at all, so
// nothing about the session is known.
func (c *TernClient) FindSession(ctx context.Context, target TargetConfig, name string) (nativeSession, error) {
	if target.isTmux() {
		return c.findTmuxSession(ctx, target, name)
	}
	out, err := c.runTern(ctx, target, []string{"ls", "--json"})
	if err != nil {
		return nativeSession{}, fmt.Errorf("native session listing failed: %w", err)
	}

	var listing sessionListResponse
	if err := decodeJSONObject(out, &listing); err != nil {
		return nativeSession{}, fmt.Errorf("native session listing returned no usable JSON: %w", err)
	}

	for _, session := range listing.Sessions {
		if session.Name != name {
			continue
		}
		found := nativeSession{Found: true, ID: session.ID}
		for _, tab := range session.Tabs {
			for _, block := range tab.Blocks {
				found.Blocks = append(found.Blocks, nativeBlock{
					ID:       block.ID,
					Evidence: blockEvidence(block.Program, block.Args, block.Command),
				})
			}
		}
		return found, nil
	}
	return nativeSession{}, nil
}

// blockEvidence renders what Tern reports about a block's command line, so a
// caller can check which program is really running in that block.
func blockEvidence(program string, args []string, command string) string {
	parts := make([]string, 0, len(args)+2)
	parts = append(parts, program)
	parts = append(parts, args...)
	parts = append(parts, command)
	return strings.Join(parts, " ")
}

// LaunchMaterialSignature is the part of this run's private launch material that
// identifies it inside a pane's own command line, wherever that target's home is
// and whether or not Tern quoted the path.
//
// It is what makes a session claimable on real launch evidence: the session name
// belongs to one request, and the material below it was written by this provider
// for that request alone.
func LaunchMaterialSignature(sessionName string) string {
	return RemoteDirectory + "/" + sessionName + "/launch.sh"
}

// paneFacts reads the target's pane listing for one native block id.
//
// present=false with err=nil means the pane tree was read and does not contain
// that block. A non-nil error means the tree could not be read.
func (c *TernClient) paneFacts(ctx context.Context, target TargetConfig, blockID int64) (present bool, cwd string, running bool, err error) {
	if target.isTmux() {
		return c.tmuxPaneFacts(ctx, target, blockID)
	}
	out, runErr := c.runTern(ctx, target, []string{"inspect", "--json"})
	if runErr != nil {
		return false, "", false, fmt.Errorf("native pane inspection failed: %w", runErr)
	}

	var tree inspectResponse
	if decodeErr := decodeJSONObject(out, &tree); decodeErr != nil {
		return false, "", false, fmt.Errorf("native pane inspection returned no usable JSON: %w", decodeErr)
	}

	for _, pane := range tree.Panes {
		if pane.ID != blockID {
			continue
		}
		// exited == nil means the pane's program is still running.
		return true, pane.CWD, pane.Exited == nil, nil
	}
	return false, "", false, nil
}

// sessionCreateResponse is the document `tern new session --json` prints.
type sessionCreateResponse struct {
	Session int64 `json:"session"`
	Tab     int64 `json:"tab"`
	Block   int64 `json:"block"`
}

// sessionLaunch is one native session creation: the name this provider chose,
// the workspace it must start in, and the command the new pane runs.
type sessionLaunch struct {
	SessionName   string
	Workspace     string
	Command       []string
	SharedSession bool
	TabTitle      string
}

func isSessionAlreadyExistsErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") || strings.Contains(msg, "duplicate") || strings.Contains(msg, "exists")
}

func isSessionNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") ||
		strings.Contains(msg, "no session") ||
		strings.Contains(msg, "no such session") ||
		strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "unknown session")
}

// CreateSession creates one Tern session (or adds a tab to an existing shared
// session) whose pane runs the launch command, and returns the native ids Tern
// reported for it.
//
// For exclusive per-request sessions (!SharedSession), this creates a new
// session with `--keep-open`. For shared sessions (SharedSession == true, e.g.
// `<ABBR>-Tasks`), it reuses an existing session via `tern new tab` (or creates
// it via `tern new session` without `--keep-open`, retrying `tern new tab` on
// concurrent creation race) and renames the tab to `launch.TabTitle`.
func (c *TernClient) CreateSession(ctx context.Context, target TargetConfig, launch sessionLaunch) (nativeSession, error) {
	if target.isTmux() {
		return c.createTmuxSession(ctx, target, launch)
	}
	if launch.SessionName == "" || launch.Workspace == "" || len(launch.Command) == 0 {
		return nativeSession{}, fmt.Errorf("a session launch needs a name, a workspace and a command")
	}

	if err := c.ensureDir(ctx, target, launch.Workspace); err != nil {
		return nativeSession{}, fmt.Errorf("failed to ensure workspace directory %q: %w", launch.Workspace, err)
	}

	if !launch.SharedSession {
		args := []string{"new", "session", launch.SessionName, "--cwd", launch.Workspace, "--keep-open", "--json", "--"}
		args = append(args, launch.Command...)

		out, err := c.runTern(ctx, target, args)
		if err != nil {
			return nativeSession{}, fmt.Errorf("tern new session failed: %w", err)
		}

		var created sessionCreateResponse
		if err := decodeJSONObject(out, &created); err != nil {
			return nativeSession{}, fmt.Errorf("tern new session returned no usable JSON: %w", err)
		}
		if created.Session == 0 || created.Block == 0 {
			return nativeSession{}, fmt.Errorf("tern new session reported no session or block id")
		}

		return nativeSession{Found: true, ID: created.Session, Blocks: []nativeBlock{{ID: created.Block}}, BlockID: created.Block}, nil
	}

	existing, findErr := c.FindSession(ctx, target, launch.SessionName)
	if findErr != nil {
		return nativeSession{}, fmt.Errorf("failed to check shared session %q: %w", launch.SessionName, findErr)
	}

	newTabArgs := append([]string{"new", "tab", launch.SessionName, "--cwd", launch.Workspace, "--json", "--"}, launch.Command...)
	newSessionArgs := append([]string{"new", "session", launch.SessionName, "--cwd", launch.Workspace, "--json", "--"}, launch.Command...)

	var out []byte
	var err error
	opName := "tern new session"
	if existing.Found {
		opName = "tern new tab"
		out, err = c.runTern(ctx, target, newTabArgs)
		if err != nil && isSessionNotFoundErr(err) {
			// Reverse race: the shared session's last auto-closing tab exited
			// between FindSession and `tern new tab`. Recreate the session,
			// falling back once more to `tern new tab` if another creator raced us.
			opName = "tern new session"
			out, err = c.runTern(ctx, target, newSessionArgs)
			if err != nil && isSessionAlreadyExistsErr(err) {
				opName = "tern new tab"
				out, err = c.runTern(ctx, target, newTabArgs)
			}
		}
	} else {
		out, err = c.runTern(ctx, target, newSessionArgs)
		if err != nil && isSessionAlreadyExistsErr(err) {
			opName = "tern new tab"
			out, err = c.runTern(ctx, target, newTabArgs)
		}
	}
	if err != nil {
		return nativeSession{}, fmt.Errorf("%s failed: %w", opName, err)
	}

	var created sessionCreateResponse
	if err := decodeJSONObject(out, &created); err != nil {
		return nativeSession{}, fmt.Errorf("%s returned no usable JSON: %w", opName, err)
	}
	if created.Session == 0 && existing.Found && existing.ID != 0 {
		created.Session = existing.ID
	}
	if created.Session == 0 && created.Block != 0 {
		if refreshed, rErr := c.FindSession(ctx, target, launch.SessionName); rErr == nil && refreshed.Found {
			created.Session = refreshed.ID
		}
	}
	if created.Session == 0 || created.Block == 0 {
		return nativeSession{}, fmt.Errorf("%s reported no session or block id", opName)
	}

	if title := strings.TrimSpace(launch.TabTitle); title != "" {
		_, _ = c.runTern(ctx, target, []string{"rename", paneSpec(launch.SessionName, created.Block), title, "--json"})
	}

	return nativeSession{Found: true, ID: created.Session, Blocks: []nativeBlock{{ID: created.Block}}, BlockID: created.Block}, nil
}

// DeployDir returns the absolute path of this request's owned deployment
// directory on the target: <home>/.amg/extensions/tern_runtime/<deployKey>.
func (c *TernClient) DeployDir(ctx context.Context, target TargetConfig, deployKey string) (string, error) {
	home, err := c.remoteHomeDir(ctx, target)
	if err != nil {
		return "", err
	}
	if home == "" {
		return "", fmt.Errorf("home directory is unknown; cannot resolve deploy directory")
	}
	return path.Join(home, RemoteDirectory, deployKey), nil
}

// ensureDir creates a directory on the target.
func (c *TernClient) ensureDir(ctx context.Context, target TargetConfig, dir string) error {
	if target.SSHHost == "" {
		return os.MkdirAll(dir, 0755)
	}
	if _, err := c.runShell(ctx, target, "mkdir -p -- "+shellQuote(dir)); err != nil {
		return err
	}
	return nil
}

// canonicalWorkspace resolves the frozen workspace to the physical path the
// TARGET itself uses.
//
// A workspace can be a symlink — on macOS /tmp is one — and Tern reports the path
// its own session resolved. The comparison is therefore made against the path
// that host resolves, never against a guess made here: locally by resolving
// symlinks in this process, remotely by asking that host's own shell for its
// physical path.
func (c *TernClient) canonicalWorkspace(ctx context.Context, target TargetConfig, workspace string) (string, error) {
	if target.SSHHost == "" {
		resolved, err := filepath.EvalSymlinks(workspace)
		if err != nil {
			return "", fmt.Errorf("workspace %q could not be resolved: %w", workspace, err)
		}
		return resolved, nil
	}

	// The path is absolute by contract, so it can never be read as an option.
	out, err := c.runShell(ctx, target, "cd "+shellQuote(workspace)+" && pwd -P")
	if err != nil {
		return "", fmt.Errorf("workspace %q could not be resolved on %q: %w", workspace, target.SSHHost, err)
	}
	resolved := strings.TrimSpace(string(out))
	if resolved == "" || !strings.HasPrefix(resolved, "/") {
		return "", fmt.Errorf("workspace %q did not resolve to an absolute path on %q (got %q)", workspace, target.SSHHost, resolved)
	}
	return resolved, nil
}

// DeployExtension writes this run's complete extension bundle into the owned,
// session-scoped directory on the target: the entrypoint and every shared module
// it imports, at the relative paths it imports them by.
//
// It returns the absolute path of the entrypoint (omp/index.ts). An incomplete
// bundle is refused before anything is written, so no partial tree is ever left
// behind for a Harness to load.
func (c *TernClient) DeployExtension(ctx context.Context, target TargetConfig, sessionName string, bundle ExtensionBundle) (string, error) {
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
// The overlay is what gives one run a fresh session without touching any global
// or project configuration: it is named by this run's own launch script, so it
// can only affect the session this provider is creating.
func (c *TernClient) DeployConfigOverlay(ctx context.Context, target TargetConfig, sessionName string, overlay []byte) (string, error) {
	return c.deployOwnedFile(ctx, target, sessionName, "amg-session.yaml", 0o644, overlay)
}

// DeployInitialInput writes this run's initial input as one private file beside
// the deployed extension and returns its absolute path.
//
// The Harness reads the file itself (the `@file` argument), so the instruction
// never has to survive a shell command line.
func (c *TernClient) DeployInitialInput(ctx context.Context, target TargetConfig, sessionName string, input []byte) (string, error) {
	return c.deployOwnedFile(ctx, target, sessionName, "initial-input.md", 0o600, input)
}

// DeployCodexMaterial writes this run's private Codex material into the
// provider-owned, session-scoped directory on the target: the SessionStart hook,
// the end report the launch script runs when the Codex process exits, and the MCP
// bridge, each rendered for this run. It returns the absolute path of the
// directory holding them.
//
// None of these is a Codex configuration file: the launch script names them in
// command-scope Codex config overrides, so neither the operator's ~/.codex
// configuration nor any project .codex directory is read, written or trusted
// differently.
func (c *TernClient) DeployCodexMaterial(ctx context.Context, target TargetConfig, sessionName string, files map[string][]byte) (string, error) {
	if len(files) == 0 {
		return "", errors.New("codex material is empty")
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	dir := ""
	for _, name := range names {
		content := files[name]
		if len(content) == 0 {
			return "", fmt.Errorf("codex material %s is empty", name)
		}
		deployed, err := c.deployOwnedFile(ctx, target, sessionName, "codex-hooks/"+name, 0o600, content)
		if err != nil {
			return "", fmt.Errorf("failed to deploy codex %s: %w", name, err)
		}
		dir = path.Dir(deployed)
	}
	return dir, nil
}

// DeployLaunchScript writes this run's private (0600) launch script — the only
// place its environment exists — and returns its absolute path.
//
// The script is deployed over stdin like every other material of this run, so
// its content never appears in any command line, and the native CLI is handed
// nothing but its path. It needs no execute bit: the interpreter is named
// explicitly on the command line that runs it.
func (c *TernClient) DeployLaunchScript(ctx context.Context, target TargetConfig, sessionName string, script []byte) (string, error) {
	return c.deployOwnedFile(ctx, target, sessionName, "launch.sh", 0o600, script)
}

// SendPaneText types text into one live pane of this provider's session, exactly
// as an operator would. `paste` inserts the text as one bracketed paste, so a
// multi-line body arrives as a single composer entry instead of being submitted
// line by line.
//
// This is the only way to hand an interactive Harness its first instruction: the
// Codex TUI rejects a non-terminal stdin outright ("stdin is not a terminal"), so
// the instruction cannot travel as a redirect; it is typed into the pane this
// provider itself only just created.
func (c *TernClient) SendPaneText(ctx context.Context, target TargetConfig, sessionName string, blockID int64, text string) error {
	if target.isTmux() {
		return c.sendTmuxPaneText(ctx, target, blockID, text)
	}
	if strings.TrimSpace(text) == "" {
		return errors.New("pane input is empty")
	}
	_, err := c.runTern(ctx, target, []string{"send", paneSpec(sessionName, blockID), "paste", text})
	return err
}

// SendPaneEnter submits whatever the pane's composer currently holds.
func (c *TernClient) SendPaneEnter(ctx context.Context, target TargetConfig, sessionName string, blockID int64) error {
	if target.isTmux() {
		return c.sendTmuxPaneEnter(ctx, target, blockID)
	}
	_, err := c.runTern(ctx, target, []string{"send", paneSpec(sessionName, blockID), "keys", "Enter"})
	return err
}

// CapturePane reads what one live pane currently shows.
//
// The read is how readiness is observed rather than guessed: a caller waits for
// the Harness's own composer to appear before typing into it, so an update dialog
// or a still-starting TUI can never swallow the instruction.
func (c *TernClient) CapturePane(ctx context.Context, target TargetConfig, sessionName string, blockID int64) (string, error) {
	if target.isTmux() {
		return c.captureTmuxPane(ctx, target, blockID)
	}
	out, err := c.runTern(ctx, target, []string{"capture", paneSpec(sessionName, blockID), "--surfaces"})
	return string(out), err
}

// paneSpec names one block inside one session, so a pane lookup can never reach a
// block of another session on the same target.
func paneSpec(sessionName string, blockID int64) string {
	return fmt.Sprintf("%s/%d", sessionName, blockID)
}

// deployOwnedFile writes one file into the provider-owned, session-scoped
// directory on the target, with the given permission bits, and returns the
// absolute path it wrote. Nothing outside that directory is ever written, and
// local and remote targets resolve the same shape:
// <home>/.amg/extensions/tern_runtime/<session>/<name>.
func (c *TernClient) deployOwnedFile(ctx context.Context, target TargetConfig, sessionName, name string, mode os.FileMode, content []byte) (string, error) {
	if strings.Contains(name, "..") {
		return "", fmt.Errorf("deployOwnedFile path %q must not contain '..'", name)
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || path.IsAbs(clean) {
		return "", fmt.Errorf("deployOwnedFile path %q is invalid or escapes session directory", name)
	}

	home, err := c.remoteHomeDir(ctx, target)
	if err != nil {
		return "", err
	}
	if home == "" {
		return "", fmt.Errorf("home directory is unknown; cannot place %s", name)
	}

	dir := path.Join(home, RemoteDirectory, sessionName)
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
		// The remote shell applies this umask to the file the redirect creates,
		// so this run's private input is never world readable on the target.
		writeCommand = "umask 077 && " + writeCommand
	}
	cmd := newOwnedCommand(ctx, "ssh", sshInvocation(target, writeCommand)...)
	cmd.Stdin = bytes.NewReader(content)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("remote %s deploy failed (%w): %s", name, err, strings.TrimSpace(stderr.String()))
	}
	return file, nil
}
