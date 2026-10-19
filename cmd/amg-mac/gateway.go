package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// GatewayConfig holds paths for the amg serve child process.
type GatewayConfig struct {
	GatewayBin    string
	DataDir       string
	Config        string
	WebDir        string
}

// GatewayManager owns the lifecycle of a single amg serve child process.
type GatewayManager struct {
	cfg    GatewayConfig
	logger *Logger

	mu         sync.Mutex
	cmd        *exec.Cmd
	childPID   int
	actualURL  string
	stopped    bool
	readyCh    chan struct{}
	doneCh     chan struct{}
	exitErr    error
}

func NewGatewayManager(cfg GatewayConfig, logger *Logger) *GatewayManager {
	return &GatewayManager{
		cfg:     cfg,
		logger:  logger,
		readyCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

// resolveRepoRoot walks up from the executable and cwd looking for go.mod.
func resolveRepoRoot() (string, bool) {
	starts := []string{}
	if exe, err := os.Executable(); err == nil {
		starts = append(starts, filepath.Dir(exe))
	}
	if wd, err := os.Getwd(); err == nil {
		starts = append(starts, wd)
	}
	for _, start := range starts {
		dir := start
		for range 8 {
			if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
				return dir, true
			}
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	return "", false
}

// defaultDataDir returns <repo>/.amg/data in a checkout, otherwise a per-user directory.
func defaultDataDir() string {
	if root, ok := resolveRepoRoot(); ok {
		return filepath.Join(root, ".amg", "data")
	}
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, "Library", "Application Support", "AMG", "data")
	}
	return filepath.Join(executableDir(), "amg-data")
}

func executableDir() string {
	if exe, err := os.Executable(); err == nil {
		return filepath.Dir(exe)
	}
	return "."
}

// resolveResource locates a repository or bundle resource directory.
// Order: bundle Resources, sibling of the executable, repository root.
func resolveResource(relPath string) (string, bool) {
	candidates := []string{
		filepath.Join(executableDir(), "..", "Resources", relPath),
		filepath.Join(executableDir(), relPath),
	}
	if root, ok := resolveRepoRoot(); ok {
		candidates = append(candidates, filepath.Join(root, relPath))
	}
	for _, candidate := range candidates {
		clean := filepath.Clean(candidate)
		if info, err := os.Stat(clean); err == nil && info.IsDir() {
			abs, err := filepath.Abs(clean)
			if err == nil {
				return abs, true
			}
			return clean, true
		}
	}
	return "", false
}

func resolveBinary() (string, error) {
	candidates := []string{
		filepath.Join(executableDir(), "amg"),
		filepath.Join(executableDir(), "..", "Resources", "bin", "amg"),
	}
	if root, ok := resolveRepoRoot(); ok {
		candidates = append(candidates, filepath.Join(root, "bin", "amg"))
	}
	for _, candidate := range candidates {
		clean := filepath.Clean(candidate)
		if info, err := os.Stat(clean); err == nil && !info.IsDir() {
			abs, err := filepath.Abs(clean)
			if err == nil {
				return abs, nil
			}
			return clean, nil
		}
	}
	if path, err := exec.LookPath("amg"); err == nil {
		return path, nil
	}
	return "", fmt.Errorf("amg binary not found; build bin/amg or pass --gateway-bin (searched %v)", candidates)
}

// Start launches amg serve on an ephemeral loopback port and captures the reported URL.
func (gm *GatewayManager) Start() error {
	gm.mu.Lock()
	if gm.cmd != nil {
		gm.mu.Unlock()
		return fmt.Errorf("gateway already started")
	}

	binPath := gm.cfg.GatewayBin
	if binPath == "" {
		resolved, err := resolveBinary()
		if err != nil {
			gm.mu.Unlock()
			return err
		}
		binPath = resolved
	} else {
		abs, err := filepath.Abs(binPath)
		if err != nil {
			gm.mu.Unlock()
			return fmt.Errorf("gateway-bin %q: %w", binPath, err)
		}
		binPath = abs
	}

	args := []string{"serve", "--listen", "127.0.0.1:0"}
	if gm.cfg.DataDir != "" {
		args = append(args, "--data-dir", gm.cfg.DataDir)
	}
	if gm.cfg.Config != "" {
		args = append(args, "--config", gm.cfg.Config)
	}
	if gm.cfg.WebDir != "" {
		args = append(args, "--web-dir", gm.cfg.WebDir)
	}
	gm.mu.Unlock()

	cmd := exec.Command(binPath, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %q: %w", binPath, err)
	}

	gm.mu.Lock()
	gm.cmd = cmd
	gm.childPID = cmd.Process.Pid
	gm.mu.Unlock()

	gm.logger.Infof("gateway started pid=%d bin=%s", gm.childPID, binPath)

	go gm.readStdout(stdout)
	go gm.readStderr(stderr)
	go func() {
		waitErr := cmd.Wait()
		gm.mu.Lock()
		gm.exitErr = waitErr
		pid := gm.childPID
		gm.mu.Unlock()
		close(gm.doneCh)
		gm.logger.Infof("gateway exited pid=%d err=%v", pid, waitErr)
	}()

	return nil
}

func (gm *GatewayManager) readStdout(r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		gm.logger.Gateway(scanner.Text())
	}
}

func (gm *GatewayManager) readStderr(r io.Reader) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := scanner.Text()
		gm.logger.Gateway(line)
		if url, ok := parseListenURL(line); ok {
			gm.mu.Lock()
			if gm.actualURL == "" {
				gm.actualURL = url
				close(gm.readyCh)
			}
			gm.mu.Unlock()
		}
	}
}

// parseListenURL extracts the gateway URL from "AMG listening http://host:port".
func parseListenURL(line string) (string, bool) {
	const marker = "AMG listening "
	idx := strings.Index(line, marker)
	if idx < 0 {
		return "", false
	}
	fields := strings.Fields(line[idx+len(marker):])
	if len(fields) == 0 {
		return "", false
	}
	url := strings.TrimSpace(fields[0])
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		return "", false
	}
	return url, true
}

// WaitForReady waits for the child to report its listen URL.
func (gm *GatewayManager) WaitForReady(ctx context.Context, timeout time.Duration) (string, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-gm.readyCh:
		gm.mu.Lock()
		defer gm.mu.Unlock()
		if gm.actualURL == "" {
			return "", fmt.Errorf("gateway reported no listen URL")
		}
		return gm.actualURL, nil
	case <-gm.doneCh:
		gm.mu.Lock()
		err := gm.exitErr
		gm.mu.Unlock()
		return "", fmt.Errorf("gateway exited before reporting listen URL: %v", err)
	case <-timer.C:
		return "", fmt.Errorf("gateway did not report listen URL within %v", timeout)
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// WaitForHealthy polls the reported URL until the HTTP server answers.
func (gm *GatewayManager) WaitForHealthy(ctx context.Context, baseURL string, timeout time.Duration) error {
	client := &http.Client{Timeout: 500 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()

	probes := []string{baseURL + "/health", baseURL + "/api/v1/health", baseURL + "/"}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-gm.doneCh:
			gm.mu.Lock()
			err := gm.exitErr
			gm.mu.Unlock()
			return fmt.Errorf("gateway exited during health probe: %v", err)
		case <-ticker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("gateway not healthy within %v", timeout)
			}
			for _, probe := range probes {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, probe, nil)
				if err != nil {
					continue
				}
				resp, err := client.Do(req)
				if err != nil {
					continue
				}
				_ = resp.Body.Close()
				if resp.StatusCode < 500 {
					gm.logger.Infof("gateway healthy url=%s status=%d", probe, resp.StatusCode)
					return nil
				}
			}
		}
	}
}

// Stop terminates only the owned child process and waits for it to be reaped.
func (gm *GatewayManager) Stop() error {
	gm.mu.Lock()
	if gm.stopped {
		gm.mu.Unlock()
		return nil
	}
	gm.stopped = true
	if gm.cmd == nil || gm.cmd.Process == nil {
		gm.mu.Unlock()
		return nil
	}
	pid := gm.childPID
	proc := gm.cmd.Process
	gm.mu.Unlock()

	gm.logger.Infof("stopping gateway pid=%d via SIGTERM", pid)
	_ = proc.Signal(syscall.SIGTERM)

	select {
	case <-gm.doneCh:
		gm.logger.Infof("gateway reaped pid=%d", pid)
		return nil
	case <-time.After(5 * time.Second):
		gm.logger.Warnf("gateway pid=%d did not exit in 5s; sending SIGKILL", pid)
		_ = proc.Signal(syscall.SIGKILL)
		select {
		case <-gm.doneCh:
			gm.logger.Infof("gateway reaped pid=%d after SIGKILL", pid)
			return nil
		case <-time.After(2 * time.Second):
			return fmt.Errorf("gateway pid=%d not reaped after SIGKILL", pid)
		}
	}
}

// URL reports the listen address the child process announced, empty until the
// gateway has reported it.
func (gm *GatewayManager) URL() string {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	return gm.actualURL
}

// DataDir is the data directory this host launches the gateway with. The operator
// management key lives inside it.
func (gm *GatewayManager) DataDir() string {
	return gm.cfg.DataDir
}