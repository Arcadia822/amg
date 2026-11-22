//go:build unix

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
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

// The regression these tests pin: one owned native invocation that stalls must
// not be able to hold the provider's serial request loop.
//
// Owning the direct child is not enough. With a zero WaitDelay, exec reads the
// invocation's stdout/stderr pipe until EOF, and a descendant that outlives the
// direct child — an SSH ProxyCommand child, or any backgrounded child — never
// closes it. ConnectTimeout does not cover that either: the connection was
// established, so ssh has nothing left to time out.

// probeHangGuard is the backstop these tests need to fail fast. Without it a
// regression blocks until the test binary's own timeout, hiding the cause.
const probeHangGuard = 8 * time.Second

// statusAnswerBudget is the most one probe may cost: the provider's own bound
// plus the pipe-wait bound that makes the cancellation itself complete.
const statusAnswerBudget = statusProbeTimeout + commandWaitDelay + 500*time.Millisecond

// hostProbeBudget mirrors the host's own runtime.status budget
// (internal/plugin runtimeStatusTimeout). The provider has to answer inside it
// even when the target it probes never answers.
const hostProbeBudget = 3 * time.Second

// healthyLocalStatusJSON is the native `status server --json` body a reachable
// session reports.
const healthyLocalStatusJSON = `{"status":"running","running":true,"version":"1.9.0","session":"amg"}`

// writeScript materialises one executable /bin/sh script.
func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("write script %s: %v", name, err)
	}
	return path
}

// stalledCLIBody is a stand-in for a native CLI whose target stopped answering.
// It holds stdout and stderr open in itself and in a descendant of its own, and
// records both pids — the invocation's own process and the descendant it leaves
// holding the pipe — so a test can prove the whole invocation group was
// cancelled rather than only one of them.
func stalledCLIBody(pidFile string) string {
	return "\nsleep 300 &\necho \"$$ $!\" > " + shellQuote(pidFile) + "\nsleep 300\n"
}

// orphanedPipeBody is the sharper shape of the same stall: the direct child
// exits at once and leaves a descendant holding the pipe, which is what ssh
// does when it stops while its ProxyCommand child is still connected.
func orphanedPipeBody(pidFile string) string {
	return "\nsleep 300 &\necho $! > " + shellQuote(pidFile) + "\nexit 0\n"
}

// healthyLocalBody answers one probe the way a running native session does.
func healthyLocalBody() string {
	return "\nprintf '%s' " + shellQuote(healthyLocalStatusJSON) + "\n"
}

// parsePIDs extracts the pids a stall script recorded.
func parsePIDs(raw string) []int {
	var pids []int
	for _, field := range strings.Fields(raw) {
		var pid int
		if _, err := fmt.Sscanf(field, "%d", &pid); err == nil && pid > 0 {
			pids = append(pids, pid)
		}
	}
	return pids
}

// awaitPIDFile waits for a stalled invocation's readiness handshake: the pids it
// recorded on disk. Waiting for that evidence instead of guessing a startup delay
// is what makes these tests deterministic — a cancel is never issued, and a probe
// is never judged, before the process they must reach provably exists.
func awaitPIDFile(t *testing.T, path string) []int {
	t.Helper()
	deadline := time.Now().Add(probeHangGuard)
	for {
		if raw, err := os.ReadFile(path); err == nil {
			if pids := parsePIDs(string(raw)); len(pids) > 0 {
				return pids
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the stalled invocation never recorded its pids in %s: the readiness handshake never completed", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitForExit asserts a pid is gone, so a cancellation can be told apart from a
// cancel that only killed the direct child.
func waitForExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process %d survived cancellation (%v): only the direct child was signalled", pid, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// probeStatus runs one runtime.status RPC under the test's own hang backstop.
func probeStatus(t *testing.T, provider *Provider, runtimeID string) (RuntimeStatusResult, time.Duration) {
	t.Helper()
	type outcome struct {
		res     RuntimeStatusResult
		err     error
		elapsed time.Duration
	}
	start := time.Now()
	done := make(chan outcome, 1)
	go func() {
		res, err := provider.HandleStatus(context.Background(), RuntimeStatusParams{RuntimeID: runtimeID})
		done <- outcome{res: res, err: err, elapsed: time.Since(start)}
	}()
	select {
	case out := <-done:
		if out.err != nil {
			t.Fatalf("runtime.status for %q returned an error instead of a status: %v", runtimeID, out.err)
		}
		return out.res, out.elapsed
	case <-time.After(probeHangGuard):
		t.Fatalf("runtime.status for %q did not answer within %s: a stalled target still holds the provider loop", runtimeID, probeHangGuard)
		return RuntimeStatusResult{}, 0
	}
}

// TestRunCommandCancelKillsTheWholeInvocationGroup covers what exec alone cannot:
// a live native invocation whose target stopped answering, with a descendant of it
// holding the stdout/stderr pipe this caller is blocked on. A cancel that signals
// only the direct child leaves that descendant alive and the caller waiting — the
// shape the live handshake stalled in.
//
// The cancel is issued only after the invocation itself reported which pids it
// started, so the test is a handshake rather than a race against process startup.
func TestRunCommandCancelKillsTheWholeInvocationGroup(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")
	stalled := writeScript(t, t.TempDir(), "stalled-herdr", stalledCLIBody(pidFile))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := NewHerdrClient().runCommand(ctx, TargetConfig{ID: "local", HerdrPath: stalled}, []string{"status", "server", "--json"})
		done <- err
	}()

	// Readiness: the invocation and the descendant holding its pipe are both
	// running, so nothing below can be explained by a command that had not
	// started yet.
	pids := awaitPIDFile(t, pidFile)

	cancel()
	start := time.Now()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a cancelled command whose pipe was held by a descendant was reported as a completed success")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("cancellation took %s: the wait outlived its own cancellation", elapsed)
		}
	case <-time.After(probeHangGuard):
		t.Fatal("runCommand never returned after cancellation: a descendant's pipe still blocks the caller")
	}

	// The whole invocation group must be gone: the CLI process and the descendant
	// that inherited its pipe.
	for _, pid := range pids {
		waitForExit(t, pid)
	}
}

// TestRunCommandReleasesWhenOnlyADescendantHoldsThePipe covers the hazard the pipe
// bound exists for, with no cancellation pending at all: the direct child has
// already exited and a descendant it left behind still holds the pipe, so nothing
// would ever write the EOF the caller waits for.
//
// The descendant is deliberately not killed by the code under test here, so the
// test removes it itself.
func TestRunCommandReleasesWhenOnlyADescendantHoldsThePipe(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "orphan.pid")
	stalled := writeScript(t, t.TempDir(), "orphaned-herdr", orphanedPipeBody(pidFile))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := NewHerdrClient().runCommand(ctx, TargetConfig{ID: "local", HerdrPath: stalled}, []string{"status", "server", "--json"})
		done <- err
	}()

	pids := awaitPIDFile(t, pidFile)
	t.Cleanup(func() {
		for _, pid := range pids {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a command whose pipe was held by a descendant was reported as a completed success")
		}
		if elapsed := time.Since(start); elapsed > statusAnswerBudget {
			t.Errorf("the call was released after %s, past its %s pipe bound", elapsed, statusAnswerBudget)
		}
	case <-time.After(probeHangGuard):
		t.Fatal("runCommand never returned while a descendant held the pipe: the wait is unbounded")
	}
}

// TestStatusProbeOfStalledTargetIsBoundedAndOffline is the provider-level
// contract: a read-only probe against a target that never answers must report
// the target offline with a visible reason, inside the provider's own bound, and
// must take its own invocation group with it.
//
// The process started here stands in for the native Herdr server, which this
// provider never started and must never signal.
func TestStatusProbeOfStalledTargetIsBoundedAndOffline(t *testing.T) {
	binDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")
	writeScript(t, binDir, "ssh", stalledCLIBody(pidFile))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	foreign := exec.Command("sleep", "300")
	if err := foreign.Start(); err != nil {
		t.Fatalf("start the foreign process: %v", err)
	}
	t.Cleanup(func() {
		_ = foreign.Process.Kill()
		_, _ = foreign.Process.Wait()
	})

	provider, _, _ := newTestProvider(t, func(cfg *ProviderConfig) {
		cfg.Targets["box-c1"] = TargetConfig{ID: "box-c1", SSHHost: "box-c1", HerdrPath: "/opt/homebrew/bin/herdr"}
	})

	res, elapsed := probeStatus(t, provider, "box-c1")
	if elapsed > statusAnswerBudget {
		t.Errorf("the probe answered after %s, past its %s budget", elapsed, statusAnswerBudget)
	}
	if res.Online {
		t.Error("a target that never answered was reported online")
	}
	if res.State != "unreachable" {
		t.Errorf("state = %q, want %q", res.State, "unreachable")
	}
	if !strings.Contains(res.Detail, "timed out") {
		t.Errorf("the probe failure is not visible in the detail: %q", res.Detail)
	}

	for _, pid := range awaitPIDFile(t, pidFile) {
		waitForExit(t, pid)
	}
	if err := syscall.Kill(foreign.Process.Pid, 0); err != nil {
		t.Errorf("a process this provider never started was cancelled too: %v", err)
	}
}

// TestLocalStatusAnswersAfterStalledRemoteProbe covers the starvation the whole
// change is about: the stalled read-only probe must release the serial loop so
// the next Runtime can answer.
func TestLocalStatusAnswersAfterStalledRemoteProbe(t *testing.T) {
	binDir := t.TempDir()
	writeScript(t, binDir, "ssh", stalledCLIBody(filepath.Join(t.TempDir(), "stalled.pids")))
	healthy := writeScript(t, t.TempDir(), "herdr", healthyLocalBody())
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	provider, _, _ := newTestProvider(t, func(cfg *ProviderConfig) {
		cfg.Targets["box-c1"] = TargetConfig{ID: "box-c1", SSHHost: "box-c1", HerdrPath: "/opt/homebrew/bin/herdr"}
		cfg.Targets["local"] = TargetConfig{ID: "local", HerdrPath: healthy}
	})

	stalled, stalledElapsed := probeStatus(t, provider, "box-c1")
	if stalledElapsed > statusAnswerBudget {
		t.Errorf("the stalled probe answered after %s, past its %s budget", stalledElapsed, statusAnswerBudget)
	}
	if stalled.Online {
		t.Error("a stalled target was reported online")
	}

	local, _ := probeStatus(t, provider, "local")
	if !local.Online || local.State != "running" {
		t.Errorf("healthy local status = %+v, want online in state %q", local, "running")
	}
	if !strings.Contains(local.Detail, "1.9.0") {
		t.Errorf("the healthy status lost its native evidence: %q", local.Detail)
	}
}

// rpcClient drives one provider process over real stdio frames.
type rpcClient struct {
	t      *testing.T
	stdin  io.WriteCloser
	stdout *bufio.Reader
	next   int64
}

// send writes one request frame and returns its id. The answer is read
// separately, so a test can keep several requests in flight at once.
func (c *rpcClient) send(method string, params any) int64 {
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
	if _, err := c.stdin.Write(append(frame, '\n')); err != nil {
		c.t.Fatalf("%s transport error: %v", method, err)
	}
	return c.next
}

// answer is one decoded reply frame.
type answer struct {
	id     int64
	result json.RawMessage
	err    *jsonrpcError
}

// readFrame reads exactly one reply, under the test's own hang backstop.
func (c *rpcClient) readFrame(method string) answer {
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

	var out outcome
	select {
	case out = <-done:
	case <-time.After(probeHangGuard):
		c.t.Fatalf("%s was not answered within %s: the provider is still blocked by an earlier request", method, probeHangGuard)
	}
	if out.err != nil {
		c.t.Fatalf("%s transport error: %v", method, out.err)
	}

	var resp struct {
		ID     int64           `json:"id"`
		Result json.RawMessage `json:"result"`
		Error  *jsonrpcError   `json:"error"`
	}
	if err := json.Unmarshal([]byte(out.line), &resp); err != nil {
		c.t.Fatalf("%s answered an unparsable frame %q: %v", method, strings.TrimSpace(out.line), err)
	}
	return answer{id: resp.ID, result: resp.Result, err: resp.Error}
}

// call sends one request and returns the raw result, the RPC error if any, and
// how long the provider took to answer.
func (c *rpcClient) call(method string, params any) (json.RawMessage, *jsonrpcError, time.Duration) {
	c.t.Helper()
	start := time.Now()
	id := c.send(method, params)
	got := c.readFrame(method)
	if got.id != id {
		c.t.Fatalf("%s was answered by frame %d, want %d: a reply for another request arrived first", method, got.id, id)
	}
	return got.result, got.err, time.Since(start)
}

// TestStdioProviderAnswersBoundedOfflineThenHealthyLocal is the end-to-end
// shape the host exercises: a real provider process, real stdio frames, a
// read-only probe against a stalled target, and the healthy Runtime answering
// afterwards without the provider process ending.
func TestStdioProviderAnswersBoundedOfflineThenHealthyLocal(t *testing.T) {
	binDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")
	writeScript(t, binDir, "ssh", stalledCLIBody(pidFile))
	healthy := writeScript(t, t.TempDir(), "herdr", healthyLocalBody())
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	pluginBin := filepath.Join(t.TempDir(), "herdr_runtime_provider")
	build := exec.Command("go", "build", "-o", pluginBin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build the provider under test: %v", err)
	}

	plugin := exec.Command(pluginBin)
	plugin.Env = append(os.Environ(),
		"AMG_HERDR_SESSION=amg-probe-smoke",
		"AMG_HERDR_JOURNAL="+filepath.Join(t.TempDir(), "smoke.journal"),
		"AMG_HERDR_BIN_LOCAL="+healthy,
	)
	stdin, err := plugin.StdinPipe()
	if err != nil {
		t.Fatalf("plugin stdin: %v", err)
	}
	stdout, err := plugin.StdoutPipe()
	if err != nil {
		t.Fatalf("plugin stdout: %v", err)
	}
	plugin.Stderr = os.Stderr
	if err := plugin.Start(); err != nil {
		t.Fatalf("start the provider: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = plugin.Process.Kill()
		_ = plugin.Wait()
	})

	client := &rpcClient{t: t, stdin: stdin, stdout: bufio.NewReader(stdout)}
	if _, rpcErr, _ := client.call("initialize", map[string]any{}); rpcErr != nil {
		t.Fatalf("initialize failed: %s", rpcErr.Message)
	}

	raw, rpcErr, elapsed := client.call("runtime.status", map[string]any{"runtime_id": "box-c1"})
	if rpcErr != nil {
		t.Fatalf("a stalled read-only target must still be reported, got error %s", rpcErr.Message)
	}
	var stalled RuntimeStatusResult
	if err := json.Unmarshal(raw, &stalled); err != nil {
		t.Fatalf("unmarshal stalled status: %v", err)
	}
	if elapsed > hostProbeBudget {
		t.Errorf("the stalled probe answered after %s, past the host's %s budget", elapsed, hostProbeBudget)
	}
	if stalled.Online {
		t.Error("a stalled target was reported online")
	}
	if stalled.State != "unreachable" {
		t.Errorf("state = %q, want %q", stalled.State, "unreachable")
	}
	if !strings.Contains(stalled.Detail, "timed out") {
		t.Errorf("the failure is not visible in the detail: %q", stalled.Detail)
	}

	rawLocal, rpcErrLocal, localElapsed := client.call("runtime.status", map[string]any{"runtime_id": "local"})
	if rpcErrLocal != nil {
		t.Fatalf("the healthy Runtime answered an error after the stalled probe: %s", rpcErrLocal.Message)
	}
	var local RuntimeStatusResult
	if err := json.Unmarshal(rawLocal, &local); err != nil {
		t.Fatalf("unmarshal local status: %v", err)
	}
	if !local.Online || local.State != "running" || !strings.Contains(local.Detail, "1.9.0") {
		t.Errorf("healthy local status = %+v, want online in state %q with its native evidence", local, "running")
	}
	if localElapsed > time.Second {
		t.Errorf("the healthy Runtime answered after %s: the stalled probe still held the provider", localElapsed)
	}

	if _, rpcErrNext, _ := client.call("runtimes", nil); rpcErrNext != nil {
		t.Fatalf("the provider stopped serving after a stalled probe: %s", rpcErrNext.Message)
	}
	if err := syscall.Kill(plugin.Process.Pid, 0); err != nil {
		t.Errorf("the provider process is gone after a stalled probe: %v", err)
	}

	for _, pid := range awaitPIDFile(t, pidFile) {
		waitForExit(t, pid)
	}
}

// TestRequestStatusLookupIsBoundedAndNextCallAnswers covers the same stall on
// the other read-only entry point. Settling an original request id also reads
// native evidence, so an unreachable target must not be able to make that query
// hold the provider either — and because the settled record is a post-dispatch
// claim, a bounded lookup may only ever be inconclusive.
func TestRequestStatusLookupIsBoundedAndNextCallAnswers(t *testing.T) {
	binDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "stalled.pids")
	writeScript(t, binDir, "ssh", stalledCLIBody(pidFile))
	healthy := writeScript(t, t.TempDir(), "herdr", healthyLocalBody())
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	provider, journal, _ := newTestProvider(t, func(cfg *ProviderConfig) {
		cfg.Targets["box-c1"] = TargetConfig{ID: "box-c1", SSHHost: "box-c1", HerdrPath: "/opt/homebrew/bin/herdr"}
		cfg.Targets["local"] = TargetConfig{ID: "local", HerdrPath: healthy}
	})

	const note = "session created but the initial instruction was not delivered"
	req := RuntimeCreateRequest{RequestID: "req-lookup-stall", Runtime: "box-c1", Harness: "omp", Workspace: "/tmp/x"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("record the attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry(provider.config.Targets["box-c1"], "amg", name))
	if err := journal.RecordCreated(req.RequestID, "w1:p1", "herdr://box-c1/amg/agent/"+name, entry, note); err != nil {
		t.Fatalf("record the creation: %v", err)
	}

	type outcome struct {
		res     RuntimeCreateResult
		err     error
		elapsed time.Duration
	}
	start := time.Now()
	done := make(chan outcome, 1)
	go func() {
		res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
			RuntimeID: "box-c1",
			RequestID: req.RequestID,
		})
		done <- outcome{res: res, err: err, elapsed: time.Since(start)}
	}()

	var got outcome
	select {
	case got = <-done:
	case <-time.After(probeHangGuard):
		t.Fatal("runtime.request_status did not answer within its guard: a stalled target still holds the provider")
	}
	if got.err != nil {
		t.Fatalf("runtime.request_status returned an error instead of a status: %v", got.err)
	}
	if budget := requestStatusLookupTimeout + commandWaitDelay + 300*time.Millisecond; got.elapsed > budget {
		t.Errorf("the lookup answered after %s, past its %s budget", got.elapsed, budget)
	}
	if got.res.Status != RuntimeStatusUnknown {
		t.Errorf("status = %q, want %q for a target that never answered", got.res.Status, RuntimeStatusUnknown)
	}
	if !strings.Contains(got.res.Error, note) {
		t.Errorf("the recorded delivery diagnostic was lost: %q", got.res.Error)
	}
	if !strings.Contains(got.res.Error, "could not be re-verified") {
		t.Errorf("the timeout is not reported as inconclusive evidence: %q", got.res.Error)
	}
	if rec, ok := journal.GetRecord(req.RequestID); !ok || rec.State != RuntimeStatusCreated || rec.Error != note {
		t.Errorf("the bounded lookup rewrote the record instead of only observing it: %+v", rec)
	}

	// And the next Runtime must still be able to answer.
	local, localElapsed := probeStatus(t, provider, "local")
	if !local.Online || local.State != "running" {
		t.Errorf("local status = %+v, want online in state %q", local, "running")
	}
	if localElapsed > time.Second {
		t.Errorf("the healthy Runtime answered after %s: the stalled lookup still held the provider", localElapsed)
	}

	for _, pid := range awaitPIDFile(t, pidFile) {
		waitForExit(t, pid)
	}
}

// buildProvider compiles the provider under test and returns its path.
func buildProvider(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "herdr_runtime_provider")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		t.Fatalf("build the provider under test: %v", err)
	}
	return bin
}

// startProvider launches one built provider process on real stdio pipes.
func startProvider(t *testing.T, binPath string, extraEnv ...string) *rpcClient {
	t.Helper()
	plugin := exec.Command(binPath)
	plugin.Env = append(os.Environ(), extraEnv...)
	stdin, err := plugin.StdinPipe()
	if err != nil {
		t.Fatalf("provider stdin: %v", err)
	}
	stdout, err := plugin.StdoutPipe()
	if err != nil {
		t.Fatalf("provider stdout: %v", err)
	}
	plugin.Stderr = os.Stderr
	if err := plugin.Start(); err != nil {
		t.Fatalf("start the provider: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = plugin.Process.Kill()
		_ = plugin.Wait()
	})
	return &rpcClient{t: t, stdin: stdin, stdout: bufio.NewReader(stdout)}
}

// awaitFile waits for a marker a fake native CLI wrote, so a test acts on a state
// the provider has reached instead of guessing a delay.
func awaitFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(probeHangGuard)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the expected state marker %s never appeared", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gotIDs renders the reply ids a test received, for a failure message.
func gotIDs(answers map[int64]answer) string {
	ids := make([]string, 0, len(answers))
	for id := range answers {
		ids = append(ids, fmt.Sprintf("%d", id))
	}
	return strings.Join(ids, ",")
}

// readAgentStartArgs returns the argv of every recorded native invocation, one
// slice per invocation. The fake native CLI terminates every argument with \001, so
// a multi-line argument can never be mistaken for an invocation boundary.
func readAgentStartArgs(t *testing.T, logPath string) [][]string {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("the fake native CLI recorded no invocation: %v", err)
	}

	var out [][]string
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" {
			continue
		}
		argv := strings.Split(line, "\x01")
		if argv[len(argv)-1] == "" {
			argv = argv[:len(argv)-1]
		}
		for i := range argv {
			argv[i] = strings.ReplaceAll(argv[i], "\x02", "\n")
		}
		out = append(out, argv)
	}
	if len(out) == 0 {
		t.Fatalf("no native invocation was recorded in %s", logPath)
	}
	return out
}

// TestCreateIsolationAndStartupContract pins two facts about one real creation.
//
// Isolation: while that creation is in flight, metadata and status are still
// answered, a request_status for the same request answers unknown instead of
// settling a record the creation is still writing, and nothing re-creates on its
// own. The creation is held open by the fake native CLI itself, which signals that
// it reached the gate, so no assertion depends on a sleep.
//
// Startup contract: the creation hands the native CLI this run's private session
// overlay and exactly one positional startup message, in that order, and never
// submits a second message.
func TestCreateIsolationAndStartupContract(t *testing.T) {
	dir := t.TempDir()
	entered := filepath.Join(dir, "create-entered")
	release := filepath.Join(dir, "create-release")
	argvLog := filepath.Join(dir, "argv.log")
	// The fake native CLI records every invocation's argv, enforces Herdr's real
	// validation outcomes (an unknown option before `--`, a payload containing a
	// newline, or a second argument separator all fail the start), and holds
	// workspace creation open until the test releases it.
	script := "\n" +
		"for a in \"$@\"; do printf '%s' \"$a\" | tr '\\n' '\\002' >> " + shellQuote(argvLog) + "; printf '\\001' >> " + shellQuote(argvLog) + "; done\n" +
		"printf '\\n' >> " + shellQuote(argvLog) + "\n" +
		"case \"$3\" in\n" +
		"  status) printf '%s' '" + healthyLocalStatusJSON + "' ;;\n" +
		"  workspace)\n" +
		"    : > " + shellQuote(entered) + "\n" +
		"    while [ ! -f " + shellQuote(release) + " ]; do sleep 0.05; done\n" +
		"    printf '%s' '{\"result\":{\"root_pane\":{\"pane_id\":\"w1:p1\"}}}' ;;\n" +
		"  agent)\n" +
		"    if [ \"$4\" = \"prompt\" ]; then\n" +
		"      echo \"unknown command: prompt\" >&2\n" +
		"      exit 2\n" +
		"    fi\n" +
		"    for a in \"$@\"; do\n" +
		"      if [ \"$(printf '%s' \"$a\" | wc -l | tr -d ' ')\" -gt 0 ]; then\n" +
		"        echo \"invalid_agent_argument: agent arguments cannot be encoded safely for the target shell\" >&2\n" +
		"        exit 1\n" +
		"      fi\n" +
		"    done\n" +
		"    if [ \"$4\" = \"start\" ]; then\n" +
		"      dashes=0\n" +
		"      for a in \"$@\"; do\n" +
		"        if [ \"$a\" = \"--\" ]; then\n" +
		"          dashes=$((dashes + 1))\n" +
		"          continue\n" +
		"        fi\n" +
		"        if [ \"$dashes\" -eq 0 ]; then\n" +
		"          case \"$a\" in\n" +
		"            --session|agent|start|--kind|--pane|--timeout) ;;\n" +
		"            -*) echo \"unknown option: $a\" >&2; exit 2 ;;\n" +
		"          esac\n" +
		"        fi\n" +
		"      done\n" +
		"      if [ \"$dashes\" -ne 1 ]; then\n" +
		"        echo \"agent_start_input_failed: the file argument would be pushed as literal message text\" >&2\n" +
		"        exit 1\n" +
		"      fi\n" +
		"    fi\n" +
		"    printf '%s' '{\"result\":{\"pane_id\":\"w1:p1\"}}' ;;\n" +
		"esac\n"
	herdrPath := writeScript(t, dir, "herdr", script)

	home := t.TempDir()
	extFixtureDir := t.TempDir()
	ompFixtureDir := filepath.Join(extFixtureDir, "extensions", "omp")
	sharedFixtureDir := filepath.Join(extFixtureDir, "extensions", "shared")
	if err := os.MkdirAll(ompFixtureDir, 0755); err != nil {
		t.Fatalf("create omp fixture dir: %v", err)
	}
	if err := os.MkdirAll(sharedFixtureDir, 0755); err != nil {
		t.Fatalf("create shared fixture dir: %v", err)
	}
	extensionSource := filepath.Join(ompFixtureDir, "index.ts")
	if err := os.WriteFile(extensionSource, []byte("export default {};\n"), 0o644); err != nil {
		t.Fatalf("write the extension fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedFixtureDir, "hints.ts"), []byte("export const TEST = 1;\n"), 0o644); err != nil {
		t.Fatalf("write the shared hints fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedFixtureDir, "endpoint.ts"), []byte("export const TEST_ENDPOINT = 1;\n"), 0o644); err != nil {
		t.Fatalf("write the shared endpoint fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedFixtureDir, "sse.ts"), []byte("export const TEST_SSE = 1;\n"), 0o644); err != nil {
		t.Fatalf("write the shared sse fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedFixtureDir, "tool_specs.ts"), []byte("export const TEST_TOOL_SPECS = 1;\n"), 0o644); err != nil {
		t.Fatalf("write the shared tool specs fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedFixtureDir, "turn_hold.ts"), []byte("export const TEST_TURN_HOLD = 1;\n"), 0o644); err != nil {
		t.Fatalf("write the shared turn hold fixture: %v", err)
	}

	const sessionName = "amg-create-isolation"
	client := startProvider(t, buildProvider(t),
		"AMG_HERDR_SESSION="+sessionName,
		"AMG_HERDR_JOURNAL="+filepath.Join(t.TempDir(), "isolation.journal"),
		"AMG_HERDR_BIN_LOCAL="+herdrPath,
		"AMG_OMP_EXTENSION_PATH="+extensionSource,
		"HOME="+home,
	)
	if _, rpcErr, _ := client.call("initialize", map[string]any{}); rpcErr != nil {
		t.Fatalf("initialize failed: %s", rpcErr.Message)
	}

	createReq := RuntimeCreateRequest{
		RequestID:   "req-create-isolation",
		TriggerID:   "trigger-isolation",
		Runtime:     "local",
		Harness:     "omp",
		Workspace:   filepath.Join(home, "workspace"),
		Args:        []string{"--model", "amg_open"},
		Instruction: "startup-message-marker",
		Event:       RuntimeEvent{ID: "event-isolation", Summary: RuntimeSummary{Title: "isolation summary", Body: "isolation body"}},
	}

	createID := client.send("runtime.create_session", createReq)
	awaitFile(t, entered)

	runtimesID := client.send("runtimes", nil)
	statusID := client.send("runtime.status", map[string]any{"runtime_id": "local"})
	activeID := client.send("runtime.request_status", map[string]any{"runtime_id": "local", "request_id": createReq.RequestID})

	answers := map[int64]answer{}
	for range 3 {
		got := client.readFrame("a read-only request during a creation")
		if _, duplicate := answers[got.id]; duplicate {
			t.Fatalf("frame %d arrived twice; got ids %s", got.id, gotIDs(answers))
		}
		answers[got.id] = got
	}
	if _, answered := answers[createID]; answered {
		t.Error("the creation answered before it was released: it was never actually in flight")
	}

	if got, ok := answers[activeID]; !ok {
		t.Errorf("no answer for runtime.request_status; got ids %s", gotIDs(answers))
	} else {
		var res RuntimeCreateResult
		if err := json.Unmarshal(got.result, &res); err != nil {
			t.Fatalf("unmarshal request_status result: %v", err)
		}
		if res.Status != RuntimeStatusUnknown {
			t.Errorf("request_status for a request with a creation in flight = %q, want %q", res.Status, RuntimeStatusUnknown)
		}
		if !strings.Contains(res.Error, "still in flight") {
			t.Errorf("the in-flight reason is not visible: %q", res.Error)
		}
	}

	if got, ok := answers[statusID]; !ok {
		t.Errorf("no answer for runtime.status; got ids %s", gotIDs(answers))
	} else {
		var st RuntimeStatusResult
		if err := json.Unmarshal(got.result, &st); err != nil {
			t.Fatalf("unmarshal status result: %v", err)
		}
		if !st.Online || st.State != "running" {
			t.Errorf("status during a creation = %+v, want online in state %q", st, "running")
		}
	}

	if got, ok := answers[runtimesID]; !ok {
		t.Errorf("no answer for runtimes; got ids %s", gotIDs(answers))
	} else {
		var specs []RuntimeSpec
		if err := json.Unmarshal(got.result, &specs); err != nil {
			t.Fatalf("unmarshal runtimes result: %v", err)
		}
		if len(specs) != 3 {
			t.Errorf("runtimes during a creation returned %d specs, want 3", len(specs))
		}
	}

	// Release the native creation: it must complete, and its own answer is the one
	// that settles it.
	if err := os.WriteFile(release, nil, 0o644); err != nil {
		t.Fatalf("release the native creation: %v", err)
	}
	created := client.readFrame("runtime.create_session")
	if created.id != createID {
		t.Fatalf("the released creation was answered by frame %d, want %d", created.id, createID)
	}
	if created.err != nil {
		t.Fatalf("the released creation answered an error: %s", created.err.Message)
	}
	var createdRes RuntimeCreateResult
	if err := json.Unmarshal(created.result, &createdRes); err != nil {
		t.Fatalf("unmarshal create result: %v", err)
	}
	if createdRes.Status != RuntimeStatusCreated {
		t.Errorf("released creation = %+v, want %q", createdRes, RuntimeStatusCreated)
	}
	if createdRes.SessionRef == "" || len(createdRes.Entry) == 0 {
		t.Errorf("the creation receipt is incomplete: %+v", createdRes)
	}

	// Exactly one answer per request and no automatic re-creation: this next answer
	// has to belong to this request, so a duplicate or extra frame fails here.
	if _, rpcErr, _ := client.call("runtimes", nil); rpcErr != nil {
		t.Fatalf("the provider stopped serving after a creation: %s", rpcErr.Message)
	}

	// The overlay is this run's own configuration document, written beside the
	// deployed extension.
	ownedDir := filepath.Join(home, ".amg", "extensions", "herdr_runtime", sessionName)
	overlayPath := filepath.Join(ownedDir, "amg-session.yaml")
	overlay, err := os.ReadFile(overlayPath)
	if err != nil {
		t.Fatalf("the session overlay was not deployed: %v", err)
	}
	if string(overlay) != "autoResume: false\n" {
		t.Errorf("overlay content = %q, want %q", string(overlay), "autoResume: false\n")
	}

	// The complete bundle is beside the overlay: the entrypoint and every shared
	// module it imports, at the specifiers it imports them by.
	for _, rel := range []string{"omp/index.ts", "shared/hints.ts", "shared/endpoint.ts", "shared/sse.ts", "shared/tool_specs.ts", "shared/turn_hold.ts"} {
		if _, err := os.Stat(filepath.Join(ownedDir, filepath.FromSlash(rel))); err != nil {
			t.Errorf("the deployed bundle is missing %s beside the overlay: %v", rel, err)
		}
	}

	// The native start must carry the flags it needs and then this run's input file
	// as a single argument, with no separator of its own: a second `--` would make
	// the native CLI push that file argument through as literal message text.
	var (
		starts int
		start  []string
	)
	for _, argv := range readAgentStartArgs(t, argvLog) {
		if len(argv) < 3 || argv[0] != "--session" || argv[1] != sessionName {
			t.Errorf("native invocation is not scoped to this provider's session: %v", argv)
		}
		if len(argv) < 4 || argv[2] != "agent" {
			continue
		}
		switch argv[3] {
		case "start":
			starts++
			start = argv
		case "prompt":
			t.Errorf("the provider submitted an agent prompt; the input file is the only path")
		}
	}
	if starts != 1 {
		t.Fatalf("the creation issued %d native agent starts, want exactly 1", starts)
	}

	agentName := StableAgentName(createReq.RequestID)
	wantInput := filepath.Join(ownedDir, agentName+".initial-input.md")
	if got := start[len(start)-1]; got != "@"+wantInput {
		t.Errorf("the start does not end with this run's input file: %q, want %q", got, "@"+wantInput)
	}

	separators := 0
	for _, arg := range start {
		if arg == "--" {
			separators++
		}
	}
	if separators != 1 {
		t.Errorf("the start carries %d argument separators, want only Herdr's own one: %v", separators, start)
	}

	after := func(flag string) string {
		for i, arg := range start {
			if arg == flag && i+1 < len(start) {
				return start[i+1]
			}
		}
		return ""
	}
	if got := after("-e"); got != filepath.Join(ownedDir, "omp", "index.ts") {
		t.Errorf("the start does not load this run's deployed extension: %q", got)
	}
	if got := after("--config"); got != overlayPath {
		t.Errorf("the start does not carry this run's overlay: %q", got)
	}

	// The input itself: exactly the composed instruction, deployed privately for
	// this agent only.
	inputBytes, err := os.ReadFile(wantInput)
	if err != nil {
		t.Fatalf("this run's initial input was not deployed: %v", err)
	}
	if string(inputBytes) != composeOperatorMessage(createReq) {
		t.Errorf("the deployed initial input (%d bytes) is not the composed instruction verbatim", len(inputBytes))
	}
	info, err := os.Stat(wantInput)
	if err != nil {
		t.Fatalf("stat the initial input: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("the initial input is %v, want 0600", perm)
	}
}
