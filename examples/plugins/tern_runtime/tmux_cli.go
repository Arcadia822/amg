package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const tmuxFormatSep = "\t"

// parseTmuxID converts a zero-based tmux native id (such as "$0" or "%0") into
// a strictly positive int64 so int64(0) remains an unambiguous "unknown" sentinel.
func parseTmuxID(prefix, raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, prefix) {
		return 0, fmt.Errorf("invalid tmux id %q: expected prefix %q", raw, prefix)
	}
	numStr := strings.TrimPrefix(raw, prefix)
	if numStr == "" {
		return 0, fmt.Errorf("invalid tmux id %q: missing numeric suffix", raw)
	}
	n, err := strconv.ParseInt(numStr, 10, 64)
	if err != nil || n < 0 || n == math.MaxInt64 {
		return 0, fmt.Errorf("invalid tmux id %q", raw)
	}
	return n + 1, nil
}

func parseTmuxSessionID(raw string) (int64, error) {
	return parseTmuxID("$", raw)
}

func parseTmuxPaneID(raw string) (int64, error) {
	return parseTmuxID("%", raw)
}

func formatTmuxSessionID(id int64) string {
	if id <= 0 {
		return ""
	}
	return fmt.Sprintf("$%d", id-1)
}

func formatTmuxPaneID(id int64) string {
	if id <= 0 {
		return ""
	}
	return fmt.Sprintf("%%%d", id-1)
}

func isTmuxNoServerErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no server running") ||
		strings.Contains(msg, "error connecting to") ||
		strings.Contains(msg, "failed to connect to server") ||
		strings.Contains(msg, "no such file or directory")
}

func (c *TernClient) runTmux(ctx context.Context, target TargetConfig, args []string) ([]byte, error) {
	return c.runTmuxWithInput(ctx, target, args, nil)
}

func (c *TernClient) runTmuxWithInput(ctx context.Context, target TargetConfig, args []string, stdin []byte) ([]byte, error) {
	if strings.TrimSpace(target.TmuxPath) == "" {
		return nil, fmt.Errorf("tmux binary not configured for target %q", target.ID)
	}
	var cmdArgs []string
	var bin string
	if target.SSHHost == "" {
		bin = target.TmuxPath
		cmdArgs = args
	} else {
		parts := make([]string, 0, len(args)+1)
		parts = append(parts, shellQuote(target.TmuxPath))
		for _, arg := range args {
			parts = append(parts, shellQuote(arg))
		}
		bin = "ssh"
		cmdArgs = sshInvocation(target, strings.Join(parts, " "))
	}
	cmd := newOwnedCommand(ctx, bin, cmdArgs...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	return runOwned(ctx, cmd)
}

func (c *TernClient) checkTmuxStatus(ctx context.Context, target TargetConfig) (bool, string, string) {
	if strings.TrimSpace(target.TmuxPath) == "" {
		return false, "unreachable", "tmux binary not configured"
	}
	out, err := c.runTmux(ctx, target, []string{"-V"})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return false, "unreachable", fmt.Sprintf("status probe timed out: %v", err)
		}
		return false, "unreachable", fmt.Sprintf("status probe failed: %v", err)
	}
	version := firstLine(out)
	if version == "" {
		version = "tmux"
	}
	return true, "running", fmt.Sprintf("%s answered; ready to manage tmux sessions", version)
}

func (c *TernClient) findTmuxSession(ctx context.Context, target TargetConfig, name string) (nativeSession, error) {
	out, err := c.runTmux(ctx, target, []string{"list-sessions", "-F", "#{session_id}\t#{session_name}"})
	if err != nil {
		if isTmuxNoServerErr(err) {
			return nativeSession{}, nil
		}
		return nativeSession{}, fmt.Errorf("tmux session listing failed: %w", err)
	}

	var sessionID int64
	foundMatch := false
	for _, line := range strings.Split(strings.TrimRight(string(out), "\r\n"), "\n") {
		if line == "" {
			continue
		}
		idPart, sessName, ok := strings.Cut(line, tmuxFormatSep)
		if !ok || sessName != name {
			continue
		}
		parsedID, parseErr := parseTmuxSessionID(idPart)
		if parseErr != nil {
			return nativeSession{}, fmt.Errorf("tmux session %q returned invalid session id: %w", name, parseErr)
		}
		sessionID = parsedID
		foundMatch = true
		break
	}
	if !foundMatch {
		return nativeSession{}, nil
	}

	paneOut, paneErr := c.runTmux(ctx, target, []string{
		"list-panes", "-t", name,
		"-F", "#{pane_id}\t#{pane_current_path}\t#{pane_dead}\t#{pane_start_command}",
	})
	if paneErr != nil {
		return nativeSession{}, fmt.Errorf("tmux pane listing for session %q failed: %w", name, paneErr)
	}

	found := nativeSession{Found: true, ID: sessionID}
	for _, line := range strings.Split(strings.TrimRight(string(paneOut), "\r\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.SplitN(line, tmuxFormatSep, 4)
		if len(fields) < 4 {
			continue
		}
		pid, parseErr := parseTmuxPaneID(fields[0])
		if parseErr != nil {
			continue
		}
		found.Blocks = append(found.Blocks, nativeBlock{
			ID:       pid,
			Evidence: fields[3],
		})
	}
	return found, nil
}

func (c *TernClient) tmuxPaneFacts(ctx context.Context, target TargetConfig, blockID int64) (present bool, cwd string, running bool, err error) {
	wantPane := formatTmuxPaneID(blockID)
	if wantPane == "" {
		return false, "", false, nil
	}
	out, runErr := c.runTmux(ctx, target, []string{"list-panes", "-a", "-F", "#{pane_id}\t#{pane_current_path}\t#{pane_dead}"})
	if runErr != nil {
		if isTmuxNoServerErr(runErr) {
			return false, "", false, nil
		}
		return false, "", false, fmt.Errorf("tmux pane inspection failed: %w", runErr)
	}
	for _, line := range strings.Split(strings.TrimRight(string(out), "\r\n"), "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, tmuxFormatSep)
		if len(fields) < 3 || fields[0] != wantPane {
			continue
		}
		return true, fields[1], fields[2] == "0", nil
	}
	return false, "", false, nil
}

func (c *TernClient) createTmuxSession(ctx context.Context, target TargetConfig, launch sessionLaunch) (nativeSession, error) {
	if launch.SessionName == "" || launch.Workspace == "" || len(launch.Command) == 0 {
		return nativeSession{}, fmt.Errorf("a session launch needs a name, a workspace and a command")
	}
	if err := c.ensureDir(ctx, target, launch.Workspace); err != nil {
		return nativeSession{}, fmt.Errorf("failed to ensure workspace directory %q: %w", launch.Workspace, err)
	}

	args := []string{
		"new-session", "-d",
		"-s", launch.SessionName,
		"-c", launch.Workspace,
		"-P", "-F", "#{session_id}\t#{pane_id}",
	}
	args = append(args, launch.Command...)

	out, err := c.runTmux(ctx, target, args)
	if err != nil {
		return nativeSession{}, fmt.Errorf("tmux new-session failed: %w", err)
	}

	line := strings.TrimSpace(string(out))
	sidPart, pidPart, ok := strings.Cut(line, tmuxFormatSep)
	if !ok {
		return nativeSession{}, fmt.Errorf("tmux new-session returned unexpected output %q", line)
	}
	sid, err := parseTmuxSessionID(sidPart)
	if err != nil {
		return nativeSession{}, fmt.Errorf("tmux new-session reported invalid session id: %w", err)
	}
	pid, err := parseTmuxPaneID(pidPart)
	if err != nil {
		return nativeSession{}, fmt.Errorf("tmux new-session reported invalid pane id: %w", err)
	}

	// Best-effort keep pane inspectable after exit, matching Tern's --keep-open.
	_, _ = c.runTmux(ctx, target, []string{"set-option", "-t", launch.SessionName, "remain-on-exit", "on"})

	return nativeSession{
		Found:   true,
		ID:      sid,
		Blocks:  []nativeBlock{{ID: pid}},
		BlockID: pid,
	}, nil
}

func (c *TernClient) sendTmuxPaneText(ctx context.Context, target TargetConfig, blockID int64, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("pane input is empty")
	}
	pane := formatTmuxPaneID(blockID)
	if pane == "" {
		return fmt.Errorf("invalid tmux pane id %d", blockID)
	}
	bufName := fmt.Sprintf("amg-%d", blockID)
	if _, err := c.runTmuxWithInput(ctx, target, []string{"load-buffer", "-b", bufName, "-"}, []byte(text)); err != nil {
		return err
	}
	_, err := c.runTmux(ctx, target, []string{"paste-buffer", "-p", "-d", "-b", bufName, "-t", pane})
	return err
}

func (c *TernClient) sendTmuxPaneEnter(ctx context.Context, target TargetConfig, blockID int64) error {
	pane := formatTmuxPaneID(blockID)
	if pane == "" {
		return fmt.Errorf("invalid tmux pane id %d", blockID)
	}
	_, err := c.runTmux(ctx, target, []string{"send-keys", "-t", pane, "Enter"})
	return err
}

func (c *TernClient) captureTmuxPane(ctx context.Context, target TargetConfig, blockID int64) (string, error) {
	pane := formatTmuxPaneID(blockID)
	if pane == "" {
		return "", fmt.Errorf("invalid tmux pane id %d", blockID)
	}
	out, err := c.runTmux(ctx, target, []string{"capture-pane", "-p", "-t", pane})
	return string(out), err
}
