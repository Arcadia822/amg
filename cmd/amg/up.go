package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
)

const (
	upUsage = `amg up [--data-dir PATH] [--listen ADDR] [--config FILE] [--web-dir PATH] [--mode local|hub] [--auth-mode none|device_oauth] [--auth-static-token-file PATH] [--retention DURATION] [-d|--detach]
amg down`
	upProbeTimeout   = 2 * time.Second
	upStartupTimeout = 15 * time.Second
	downStopTimeout  = 10 * time.Second
)

func amgStateDir() string {
	return filepath.Dir(clientconfig.Path(""))
}

func gatewayPIDPath() string {
	return filepath.Join(amgStateDir(), "gateway.pid")
}

func gatewayLogPath() string {
	return filepath.Join(amgStateDir(), "gateway.log")
}

func defaultGatewayDataDir() string {
	return filepath.Join(amgStateDir(), "data")
}

func probeURLForListen(listen string) (string, error) {
	host, port, err := net.SplitHostPort(strings.TrimSpace(listen))
	if err != nil {
		return "", fmt.Errorf("invalid --listen address %q: %w", listen, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port), nil
}

func saveClientBindingFromHello(gatewayURL string, id GatewayIdentity) error {
	return clientconfig.Save(clientconfig.Path(""), &clientconfig.Config{
		Schema:     clientconfig.Schema,
		GatewayURL: gatewayURL,
		VerifiedAt: time.Now().UTC(),
		Gateway: clientconfig.Gateway{
			Name:           id.Name,
			Version:        id.Version,
			Protocol:       id.Protocol,
			Mode:           id.Mode,
			AuthMode:       id.AuthMode,
			TrustedNetwork: id.TrustedNetwork,
		},
	})
}

func printUpBanner(w io.Writer, heading, gatewayURL string, id GatewayIdentity, pid int, logPath string) {
	fmt.Fprintln(w, heading)
	fmt.Fprintf(w, "  Gateway:  %s\n", gatewayURL)
	fmt.Fprintf(w, "  Web UI:   %s/\n", strings.TrimRight(gatewayURL, "/"))
	if id.Version != "" || id.Protocol != "" || id.Mode != "" {
		fmt.Fprintf(w, "  Version:  %s (protocol %s, mode %s)\n", id.Version, id.Protocol, id.Mode)
	}
	if pid > 0 {
		fmt.Fprintf(w, "  PID:      %d (stop with: amg down)\n", pid)
	}
	if logPath != "" {
		fmt.Fprintf(w, "  Log:      %s\n", logPath)
	}
	fmt.Fprintln(w, "  Next steps:")
	fmt.Fprintln(w, "    amg status")
	fmt.Fprintln(w, "    amg doctor")
	fmt.Fprintln(w, "    amg setup <harness>")
}

func runUp(args []string) error {
	f := flag.NewFlagSet("up", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dataDir := f.String("data-dir", "", "Persistent gateway state directory (default: ~/.amg/data)")
	listen := f.String("listen", "127.0.0.1:17890", "HTTP listen address")
	retention := f.Duration("retention", 30*24*time.Hour, "Finite event retention duration")
	config := f.String("config", "", "JSON App/agent/subscription configuration file")
	webDir := f.String("web-dir", "web", "Shared UI assets directory")
	mode := f.String("mode", "", "Deployment mode (local or hub); defaults to AMG_MODE or 'local'")
	authMode := f.String("auth-mode", "", "Hub authentication mode (none or device_oauth); defaults to AMG_AUTH_MODE, config, or 'none'")
	authStaticTokenFile := f.String("auth-static-token-file", "", "Path to 0600 static admin bearer token file")
	var detach bool
	f.BoolVar(&detach, "detach", false, "Run gateway detached in the background")
	f.BoolVar(&detach, "d", false, "Run gateway detached in the background (shorthand)")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(upUsage)
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s\n%s", strings.Join(f.Args(), " "), upUsage)
	}

	resolvedDataDir := strings.TrimSpace(*dataDir)
	if resolvedDataDir == "" {
		resolvedDataDir = defaultGatewayDataDir()
	}
	if err := os.MkdirAll(resolvedDataDir, 0o700); err != nil {
		return fmt.Errorf("failed to create data directory %s: %w", resolvedDataDir, err)
	}

	probeURL, err := probeURLForListen(*listen)
	if err != nil {
		return err
	}
	probeClient := &http.Client{Timeout: upProbeTimeout}
	if id, probeErr := probeGatewayHello(context.Background(), probeClient, probeURL); probeErr == nil {
		if saveErr := saveClientBindingFromHello(probeURL, id); saveErr != nil {
			return fmt.Errorf("gateway is healthy at %s, but failed to save client binding: %w", probeURL, saveErr)
		}
		printUpBanner(os.Stdout, "AMG gateway is already running.", probeURL, id, 0, "")
		return nil
	}

	serveArgs := []string{
		"--data-dir", resolvedDataDir,
		"--listen", *listen,
		"--retention", retention.String(),
		"--web-dir", *webDir,
	}
	if strings.TrimSpace(*config) != "" {
		serveArgs = append(serveArgs, "--config", *config)
	}
	if strings.TrimSpace(*mode) != "" {
		serveArgs = append(serveArgs, "--mode", *mode)
	}
	if strings.TrimSpace(*authMode) != "" {
		serveArgs = append(serveArgs, "--auth-mode", *authMode)
	}
	if strings.TrimSpace(*authStaticTokenFile) != "" {
		serveArgs = append(serveArgs, "--auth-static-token-file", *authStaticTokenFile)
	}

	if detach {
		return startDetachedGateway(serveArgs, probeURL, probeClient)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		id, ok := waitForGatewayHello(ctx, probeClient, probeURL, nil, upStartupTimeout)
		if !ok {
			return
		}
		if err := saveClientBindingFromHello(probeURL, id); err != nil {
			fmt.Fprintf(os.Stderr, "WARNING: failed to save client binding: %v\n", err)
		}
		printUpBanner(os.Stdout, "AMG gateway started.", probeURL, id, 0, "")
	}()
	return serve(serveArgs)
}

func waitForGatewayHello(ctx context.Context, client *http.Client, probeURL string, exitCh <-chan error, timeout time.Duration) (GatewayIdentity, bool) {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if id, err := probeGatewayHello(ctx, client, probeURL); err == nil {
			return id, true
		}
		if time.Now().After(deadline) {
			return GatewayIdentity{}, false
		}
		select {
		case <-ctx.Done():
			return GatewayIdentity{}, false
		case <-exitCh:
			return GatewayIdentity{}, false
		case <-ticker.C:
		}
	}
}

func startDetachedGateway(serveArgs []string, probeURL string, probeClient *http.Client) error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("failed to resolve amg executable: %w", err)
	}
	stateDir := amgStateDir()
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return fmt.Errorf("failed to create state directory %s: %w", stateDir, err)
	}
	logPath := gatewayLogPath()
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("failed to open gateway log %s: %w", logPath, err)
	}
	defer func() { _ = logFile.Close() }()

	cmd := exec.Command(exe, append([]string{"serve"}, serveArgs...)...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start detached gateway: %w", err)
	}
	pid := cmd.Process.Pid
	pidPath := gatewayPIDPath()
	if err := writePrivateFile(pidPath, []byte(fmt.Sprintf("%d\n", pid))); err != nil {
		_ = cmd.Process.Kill()
		return fmt.Errorf("failed to write gateway PID file %s: %w", pidPath, err)
	}

	exitCh := make(chan error, 1)
	go func() { exitCh <- cmd.Wait() }()

	deadline := time.Now().Add(upStartupTimeout)
	for {
		if id, probeErr := probeGatewayHello(context.Background(), probeClient, probeURL); probeErr == nil {
			if saveErr := saveClientBindingFromHello(probeURL, id); saveErr != nil {
				return fmt.Errorf("gateway started (pid %d) at %s, but failed to save client binding: %w", pid, probeURL, saveErr)
			}
			printUpBanner(os.Stdout, "AMG gateway started in background.", probeURL, id, pid, logPath)
			return nil
		}
		select {
		case waitErr := <-exitCh:
			_ = os.Remove(pidPath)
			if waitErr != nil {
				return fmt.Errorf("detached gateway exited early (%v); inspect %s", waitErr, logPath)
			}
			return fmt.Errorf("detached gateway exited before answering /api/v1/hello; inspect %s", logPath)
		case <-time.After(100 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for gateway at %s (pid %d); inspect %s", probeURL, pid, logPath)
		}
	}
}

func runDown(args []string) error {
	f := flag.NewFlagSet("down", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(upUsage)
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %s\n%s", strings.Join(f.Args(), " "), upUsage)
	}
	pidPath := gatewayPIDPath()
	raw, err := os.ReadFile(pidPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			fmt.Printf("No detached AMG gateway PID file found at %s.\n", pidPath)
			return nil
		}
		return fmt.Errorf("failed to read PID file %s: %w", pidPath, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		return fmt.Errorf("invalid PID %q in %s", strings.TrimSpace(string(raw)), pidPath)
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return fmt.Errorf("failed to find process %d: %w", pid, err)
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			_ = os.Remove(pidPath)
			fmt.Printf("Detached AMG gateway (pid %d) was already stopped; removed stale PID file.\n", pid)
			return nil
		}
		return fmt.Errorf("failed to stop gateway process %d: %w", pid, err)
	}
	deadline := time.Now().Add(downStopTimeout)
	for time.Now().Before(deadline) {
		err := proc.Signal(syscall.Signal(0))
		if err != nil && (errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH)) {
			_ = os.Remove(pidPath)
			fmt.Printf("AMG gateway stopped (pid %d).\n", pid)
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for gateway process %d to stop; PID file retained at %s", pid, pidPath)
}

func writePrivateFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+"-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
