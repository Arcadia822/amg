//go:build unix

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// rpcTestClient drives one running provider subprocess over real stdio pipes,
// matching how the AMG Host communicates with plugin runtimes.
type rpcTestClient struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	next   int64
}

// rpcTestAnswer captures one decoded JSON-RPC response frame.
type rpcTestAnswer struct {
	id     any
	result json.RawMessage
	err    *jsonrpcError
}

func (c *rpcTestClient) send(method string, params any) int64 {
	c.t.Helper()
	c.next++
	req := map[string]any{"jsonrpc": "2.0", "id": c.next, "method": method}
	if params != nil {
		req["params"] = params
	}
	frame, err := json.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal %s request: %v", method, err)
	}
	frame = append(frame, '\n')
	if _, err := c.stdin.Write(frame); err != nil {
		c.t.Fatalf("%s write frame: %v", method, err)
	}
	return c.next
}

func (c *rpcTestClient) sendRaw(line string) {
	c.t.Helper()
	if !strings.HasSuffix(line, "\n") {
		line += "\n"
	}
	if _, err := c.stdin.Write([]byte(line)); err != nil {
		c.t.Fatalf("sendRaw: %v", err)
	}
}

func (c *rpcTestClient) tryReadFrame() (rpcTestAnswer, error) {
	c.t.Helper()
	type outcome struct {
		line string
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		line, err := c.stdout.ReadString('\n')
		done <- outcome{line: line, err: err}
	}()

	select {
	case out := <-done:
		if out.err != nil {
			return rpcTestAnswer{}, out.err
		}
		var resp struct {
			ID     any             `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *jsonrpcError   `json:"error"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(out.line)), &resp); err != nil {
			return rpcTestAnswer{}, fmt.Errorf("unmarshal RPC response: %w (raw: %q)", err, out.line)
		}
		return rpcTestAnswer{id: resp.ID, result: resp.Result, err: resp.Error}, nil
	case <-time.After(probeHangGuard):
		return rpcTestAnswer{}, fmt.Errorf("timed out waiting for RPC frame reply")
	}
}

func (c *rpcTestClient) readFrame() rpcTestAnswer {
	c.t.Helper()
	ans, err := c.tryReadFrame()
	if err != nil {
		c.t.Fatalf("read RPC frame: %v", err)
	}
	return ans
}

func buildTernProvider(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "tern_runtime_bin")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build tern_runtime provider: %v", err)
	}
	return bin
}

func startTernProvider(t *testing.T, binPath string, extraEnv ...string) *rpcTestClient {
	t.Helper()
	cmd := exec.Command(binPath)
	cmd.Env = append(os.Environ(), extraEnv...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start provider %s: %v", binPath, err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return &rpcTestClient{
		t:      t,
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 64*1024),
	}
}

// writeRPCFakeTern generates a fake native Tern executable that behaves like a real
// target for creation tests: before `new` runs, `ls --json` reports no session so
// collision pre-flight checks pass; once `new` runs, it creates a marker file so
// subsequent `ls` calls report the session with the created session and block IDs,
// satisfying post-creation native verification.
func writeRPCFakeTern(t *testing.T, sessionName, workspace string, sessionID, blockID int64, newBody ...string) string {
	t.Helper()
	marker := filepath.Join(t.TempDir(), "created-marker")
	listing := listingJSON(sessionName, sessionID, blockID, workspace)
	tree := treeJSON(blockID, workspace)
	createJSON := fmt.Sprintf(`{"session":%d,"tab":%d,"block":%d}`, sessionID, sessionID+1, blockID)

	newAction := "\t: > " + shellQuote(marker) + "\n\tcat <<'AMG_EOF'\n" + createJSON + "\nAMG_EOF\n"
	if len(newBody) > 0 && newBody[0] != "" {
		newAction = "\t: > " + shellQuote(marker) + "\n" + newBody[0]
	}

	body := fmt.Sprintf(`#!/bin/sh
case "$1" in
--version)
	echo "tern 9.9.9 (fake)"
	;;
ls)
	if [ -f %s ]; then
		cat <<'AMG_EOF'
%s
AMG_EOF
	else
		echo '{"sessions":[],"detached":[]}'
	fi
	;;
inspect)
	cat <<'AMG_EOF'
%s
AMG_EOF
	;;
new)
%s	;;
*)
	exit 0
	;;
esac
exit 0
`, shellQuote(marker), listing, tree, newAction)

	return writeScript(t, t.TempDir(), "rpc-fake-tern", body)
}

// TestRPCFrame4_5MiBInstructionSupported verifies that an instruction of 4.5 MiB
// (which produces a JSON wire frame > 4.5 MiB, exceeding the legacy 4 MiB scanner ceiling)
// is correctly framed, read, unmarshalled, and dispatched to session creation rather than
// causing the plugin to crash or silently exit with EOF.
func TestRPCFrame4_5MiBInstructionSupported(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)

	instructionSize := int(4.5 * 1024 * 1024)
	req := localCreateRequest(home, strings.Repeat("A", instructionSize))
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeRPCFakeTern(t, sessionName, req.Workspace, 360777252865, 360777252867)

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	initID := client.send("initialize", map[string]any{})
	initAns := client.readFrame()
	if initAns.err != nil {
		t.Fatalf("initialize failed: %v", initAns.err)
	}

	client.send("runtime.create_session", req)
	createAns := client.readFrame()
	if createAns.err != nil {
		t.Fatalf("unexpected RPC error on 4.5MiB frame: %v", createAns.err)
	}

	var res RuntimeCreateResult
	if err := json.Unmarshal(createAns.result, &res); err != nil {
		t.Fatalf("unmarshal create result: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected created status, got %q (error: %s)", res.Status, res.Error)
	}
	_ = initID
}

// TestRPCFrameRejectionAboveBound verifies that an instruction above maxInitialInputBytes
// (5 MiB) is framed and unmarshalled across the RPC boundary and rejected explicitly by
// the provider, returning an informative rejection response rather than an EOF crash.
func TestRPCFrameRejectionAboveBound(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)

	req := localCreateRequest(home, strings.Repeat("B", maxInitialInputBytes+1024))
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeRPCFakeTern(t, sessionName, req.Workspace, 360777252865, 360777252867)

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.send("initialize", map[string]any{})
	client.readFrame()

	client.send("runtime.create_session", req)
	createAns := client.readFrame()
	if createAns.err != nil {
		t.Fatalf("unexpected RPC transport error: %v", createAns.err)
	}

	var res RuntimeCreateResult
	if err := json.Unmarshal(createAns.result, &res); err != nil {
		t.Fatalf("unmarshal create result: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Fatalf("expected rejected status for oversized input, got %q (error: %s)", res.Status, res.Error)
	}
	if !strings.Contains(res.Error, "bound for one file argument") {
		t.Errorf("expected rejection reason to mention bound, got: %s", res.Error)
	}
}

// TestRPCFrameDecodeErrorVisibleAndRecoverable verifies that invalid JSON produces
// a parse error frame (-32700) and does not kill the server's read loop, keeping stdio
// open for subsequent valid requests.
func TestRPCFrameDecodeErrorVisibleAndRecoverable(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: emptyListingJSON(),
		Tree:    emptyTreeJSON(),
	})

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.sendRaw("this is not valid json")
	ans := client.readFrame()
	if ans.err == nil {
		t.Fatalf("expected RPC parse error, got nil")
	}
	if ans.err.Code != -32700 {
		t.Errorf("expected error code -32700, got %d (message: %s)", ans.err.Code, ans.err.Message)
	}

	initID := client.send("initialize", map[string]any{})
	initAns := client.readFrame()
	if initAns.err != nil {
		t.Fatalf("expected successful initialize after parse error, got: %v", initAns.err)
	}
	_ = initID
}

// TestSIGTERMCancelsNativeInvocationAndReclaimsProcessGroup verifies that when
// SIGTERM arrives while a native invocation is running, the server's root context
// cancellation triggers SIGKILL on the active native invocation's whole process group
// (reclaiming direct child and background grandchildren holding pipes), rather than
// exiting immediately and leaving orphaned processes behind.
func TestSIGTERMCancelsNativeInvocationAndReclaimsProcessGroup(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")

	// Promptly register cleanup for recorded PIDs so that running red against an
	// old snapshot (which leaks child process groups) cleans up safely without leaks.
	t.Cleanup(func() {
		if raw, err := os.ReadFile(pidFile); err == nil {
			for _, pid := range parsePIDs(string(raw)) {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})

	body := stalledBody(pidFile)
	if !strings.HasPrefix(body, "#!") {
		body = "#!/bin/sh\n" + body
	}
	script := writeScript(t, t.TempDir(), "stalled-tern", body)

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.send("runtime.status", RuntimeStatusParams{RuntimeID: RuntimeIDLocal})

	pids := awaitPIDFile(t, pidFile)
	if len(pids) < 2 {
		t.Fatalf("expected at least 2 pids recorded in %s, got: %v", pidFile, pids)
	}

	if err := client.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("failed to send SIGTERM: %v", err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- client.cmd.Wait()
	}()

	select {
	case <-waitDone:
	case <-time.After(probeHangGuard):
		t.Fatalf("provider process did not exit after SIGTERM")
	}

	for _, pid := range pids {
		waitForExit(t, pid)
	}
}

// TestSIGTERMWhileScannerBlockedExitsCleanly verifies that when the server is idle
// (with scanner blocked reading os.Stdin), receiving SIGTERM causes the server to
// unblock and terminate promptly. It uses the completed initialize round-trip as
// deterministic proof of server readiness, without sleep-based guesses.
func TestSIGTERMWhileScannerBlockedExitsCleanly(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: emptyListingJSON(),
		Tree:    emptyTreeJSON(),
	})

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.send("initialize", map[string]any{})
	initAns := client.readFrame()
	if initAns.err != nil {
		t.Fatalf("initialize failed: %v", initAns.err)
	}

	// Readiness is established by the completed round trip above.
	if err := client.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("failed to send SIGTERM: %v", err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- client.cmd.Wait()
	}()

	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("provider failed to exit while scanner was blocked on stdin")
	}
}

// TestStdinCloseCancelsNativeInvocationAndReclaimsProcessGroup verifies that when
// the host closes stdin, the server cancels its root context and cleans up any
// active native invocation and its descendant processes holding pipes.
func TestStdinCloseCancelsNativeInvocationAndReclaimsProcessGroup(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")

	// Promptly register cleanup for recorded PIDs so that running red against an
	// old snapshot (which leaks child process groups) cleans up safely without leaks.
	t.Cleanup(func() {
		if raw, err := os.ReadFile(pidFile); err == nil {
			for _, pid := range parsePIDs(string(raw)) {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})

	body := stalledBody(pidFile)
	if !strings.HasPrefix(body, "#!") {
		body = "#!/bin/sh\n" + body
	}
	script := writeScript(t, t.TempDir(), "stalled-tern", body)

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.send("runtime.status", RuntimeStatusParams{RuntimeID: RuntimeIDLocal})
	pids := awaitPIDFile(t, pidFile)

	if err := client.stdin.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- client.cmd.Wait()
	}()

	select {
	case <-waitDone:
	case <-time.After(probeHangGuard):
		t.Fatalf("provider process did not exit after stdin closed")
	}

	for _, pid := range pids {
		waitForExit(t, pid)
	}
}

// TestReadOnlyLaneNotBlockedByInFlightCreate verifies that while a native creation
// is running, read-only requests (like runtime.status) are dispatched and answered
// concurrently on the read lane without being queued behind creation.
func TestReadOnlyLaneNotBlockedByInFlightCreate(t *testing.T) {
	home := t.TempDir()
	fakeExtension(t)

	gate := filepath.Join(t.TempDir(), "gate")
	release := filepath.Join(t.TempDir(), "release")

	req := localCreateRequest(home, "hello world")
	sessionName, _ := TernSessionName(req.RequestID)

	newBody := "\t: > " + shellQuote(gate) + "\n" +
		"\twhile [ ! -f " + shellQuote(release) + " ]; do sleep 0.05; done\n" +
		"\tcat <<'AMG_EOF'\n" +
		fmt.Sprintf(`{"session":%d,"tab":%d,"block":%d}`, 17, 18, 19) + "\nAMG_EOF\n"

	script := writeRPCFakeTern(t, sessionName, req.Workspace, 17, 19, newBody)

	bin := buildTernProvider(t)
	client := startTernProvider(t, bin,
		"HOME="+home,
		"AMG_TERN_BIN_LOCAL="+script,
		"AMG_TERN_JOURNAL="+filepath.Join(t.TempDir(), "test.journal"),
		"AMG_OMP_EXTENSION_PATH="+os.Getenv("AMG_OMP_EXTENSION_PATH"),
	)

	client.send("initialize", map[string]any{})
	client.readFrame()

	createID := client.send("runtime.create_session", req)
	awaitFile(t, gate, probeHangGuard)

	start := time.Now()
	statusID := client.send("runtime.status", RuntimeStatusParams{RuntimeID: RuntimeIDLocal})
	statusAns := client.readFrame()
	elapsed := time.Since(start)

	if statusAns.id != float64(statusID) && statusAns.id != statusID {
		t.Fatalf("expected status answer for id %d, got %v", statusID, statusAns.id)
	}
	if elapsed > 2*time.Second {
		t.Errorf("read-only status took %v while create in flight; should not be blocked", elapsed)
	}

	if err := os.WriteFile(release, []byte("ok"), 0o644); err != nil {
		t.Fatalf("failed to release create: %v", err)
	}

	createAns := client.readFrame()
	if createAns.id != float64(createID) && createAns.id != createID {
		t.Fatalf("expected create answer for id %d, got %v", createID, createAns.id)
	}
	_ = createID
}
