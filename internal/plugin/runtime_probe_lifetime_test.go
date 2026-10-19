package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// slowStatusPluginSource is a real runtime provider process whose status probe
// answers slower than a caller is willing to wait, or optionally closes stdout
// while keeping stdin open to test terminal stream broadcast semantics.
const slowStatusPluginSource = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"
)

type req struct {
	JSONRPC string          ` + "`json:\"jsonrpc\"`" + `
	ID      int64           ` + "`json:\"id\"`" + `
	Method  string          ` + "`json:\"method\"`" + `
	Params  json.RawMessage ` + "`json:\"params\"`" + `
}

func main() {
	delay, _ := strconv.Atoi(os.Getenv("SLOW_STATUS_MS"))
	closeStdout := os.Getenv("CLOSE_STDOUT_FIRST") == "1"
	out := bufio.NewWriter(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var r req
		if err := json.Unmarshal(line, &r); err != nil {
			continue
		}
		var result any
		switch r.Method {
		case "initialize":
			result = map[string]any{"protocol_version": 1, "plugin_id": "slowprobe"}
		case "apps":
			result = []any{}
		case "runtimes":
			result = []map[string]any{{"id": "slow_target", "name": "Slow Target"}}
		case "runtime.status":
			if closeStdout {
				_ = os.Stdout.Close()
				for in.Scan() {
				}
				return
			}
			time.Sleep(time.Duration(delay) * time.Millisecond)
			result = map[string]any{
				"runtime_id": "slow_target",
				"online":     true,
				"state":      "running",
				"detail":     fmt.Sprintf("answered after %dms", delay),
			}
		default:
			result = map[string]any{}
		}
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": r.ID, "result": result})
		out.Write(b)
		out.WriteByte('\n')
		out.Flush()
	}
}
`

// writeSlowStatusPlugin materialises that fixture in a temp module and returns the
// directory holding its manifest. The provider is launched as the single executable
// built here, never through a wrapper such as `go run`: a wrapper is a second process,
// and stopping the process the host tracks would leave that wrapper's child behind
// holding every pipe the plugin was given.
func writeSlowStatusPlugin(t *testing.T, answerMS int, closeStdout bool) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module slowprobe\n\ngo 1.27.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(slowStatusPluginSource), 0o644); err != nil {
		t.Fatalf("write slow status main.go: %v", err)
	}
	binary := filepath.Join(dir, "slowprobe")
	build := exec.Command("go", "build", "-o", binary, ".")
	build.Dir = dir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build slow status fixture: %v\n%s", err, out)
	}
	envClose := "0"
	if closeStdout {
		envClose = "1"
	}
	manifest := fmt.Sprintf(
		`{"id":"slowprobe","name":"Slow Probe","version":"1.0.0","protocol_version":1,"command":%q,"env":{"SLOW_STATUS_MS":"%d","CLOSE_STDOUT_FIRST":%q},"runtimes":[{"id":"slow_target","name":"Slow Target"}]}`,
		binary, answerMS, envClose)
	if err := os.WriteFile(filepath.Join(dir, "plugin.json"), []byte(manifest), 0o644); err != nil {
		t.Fatalf("write slow status manifest: %v", err)
	}
	return dir
}

// pluginProcessAlive reports whether pid is still a process of this user. It is how
// this test proves the provider it stopped left no descendant holding its pipes.
func pluginProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// TestStatusProbeDeadlineDoesNotEndPluginProcess pins the boundary between one
// caller's patience and the plugin process's lifecycle, against a real provider
// process (a separate executable on real stdio pipes, not a stub):
//
//   - an expired deadline and an explicit in-flight cancel are each one failed call,
//     reported as unavailable with a reason, and neither ends the process;
//   - the later call that shares that process is answered by the plugin's own report,
//     so the replies the abandoned calls produced are discarded rather than read as
//     the later call's answer;
//   - stopping the plugin releases a caller already waiting on a reply.
//
// Before the fix the expired probe tore the process down through
// shutdownGeneration, and the later probe reported "plugin slowprobe is not running".
func TestStatusProbeDeadlineDoesNotEndPluginProcess(t *testing.T) {
	reg := newRegistry(t)
	// This test performs the poll's own call itself, so polling is stopped first: a
	// background probe could otherwise answer for this test or race its probe cache.
	reg.pollCancel()
	if err := reg.Install(context.Background(), writeSlowStatusPlugin(t, 600, false)); err != nil {
		t.Fatalf("install slow status plugin: %v", err)
	}

	reg.mu.RLock()
	host := reg.hosts["slowprobe"]
	reg.mu.RUnlock()
	if host == nil {
		t.Fatal("expected the fixture plugin host to be installed")
	}
	declared := host.DeclaredRuntimes()
	if len(declared) != 1 || declared[0].ID != "slow_target" {
		t.Fatalf("expected exactly the declared slow_target runtime, got %+v", declared)
	}
	spec := declared[0]

	host.mu.Lock()
	generation := host.gen
	host.mu.Unlock()

	// 1. One expired probe is a failed probe, never a lifecycle decision.
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 150*time.Millisecond)
	expired := host.RuntimeStatus(shortCtx, spec)
	cancelShort()
	if expired.Online {
		t.Errorf("expected the probe whose deadline expired to stay offline, got %+v", expired)
	}
	if expired.Error == "" {
		t.Error("expected the expired probe to record why the target was reported unavailable")
	}

	// Drop probe cache so the cancel probe below issues a real waiting RPC round-trip.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	host.mu.Unlock()

	// 2. An explicit cancel while the call is in flight is the same fact: the caller
	// stopped waiting, the plugin did not stop working.
	cancelCtx, cancelInFlight := context.WithCancel(context.Background())
	cancelled := make(chan model.RuntimeSpec, 1)
	go func() { cancelled <- host.RuntimeStatus(cancelCtx, spec) }()
	time.Sleep(100 * time.Millisecond)
	cancelInFlight()
	select {
	case got := <-cancelled:
		if got.Online {
			t.Errorf("expected the cancelled probe to stay offline, got %+v", got)
		}
		if got.Error == "" {
			t.Error("expected the cancelled probe to record why the target was reported unavailable")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled probe did not return")
	}

	// Drop probe cache so the subsequent probe issues a real RPC round-trip.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	host.mu.Unlock()

	// 3. The same process must still answer, and the replies produced by the two
	// abandoned calls must be discarded instead of delivered as this call's answer.
	liveCtx, cancelLive := context.WithTimeout(context.Background(), 10*time.Second)
	live := host.RuntimeStatus(liveCtx, spec)
	cancelLive()
	if !live.Online {
		t.Fatalf("a caller giving up on its probe ended the plugin process: the later probe reported %q", live.Error)
	}
	if live.Error != "" {
		t.Errorf("expected a healthy probe to carry no failure, got %q", live.Error)
	}
	if live.LastHeartbeatAt == nil {
		t.Error("expected the successful probe to advance the last-success heartbeat")
	}

	// 4. The process that answered is the same generation: nothing was restarted.
	host.mu.Lock()
	after := host.gen
	host.mu.Unlock()
	if after != generation {
		t.Errorf("expected the same process generation to survive the abandoned calls, got generation %d then %d", generation, after)
	}

	// Drop probe cache so the Close test issues a genuine waiting RPC round-trip.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	pid := 0
	if host.cmd != nil && host.cmd.Process != nil {
		pid = host.cmd.Process.Pid
	}
	host.mu.Unlock()
	if pid == 0 {
		t.Fatal("expected the fixture to have a live provider process")
	}

	// 5. Stopping the plugin releases a caller already waiting on a reply, and the host
	// then reports the plugin stopped instead of waiting on a process that is gone.
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelWait()
	waiting := make(chan model.RuntimeSpec, 1)
	go func() { waiting <- host.RuntimeStatus(waitCtx, spec) }()
	time.Sleep(50 * time.Millisecond)
	if err := reg.Close(); err != nil {
		t.Fatalf("close registry: %v", err)
	}
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("stopping the plugin did not release the caller waiting on its reply")
	}

	// The stopped provider is gone, not merely unresponsive: a survivor would keep the
	// pipes this test handed it open past the end of the test.
	gone := time.Now().Add(5 * time.Second)
	for pluginProcessAlive(pid) {
		if time.Now().After(gone) {
			t.Fatalf("provider process %d survived the stop", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The released caller's own probe is cached like any other; the stopped plugin is
	// asserted with a real probe, so the cache is dropped rather than reused.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	host.mu.Unlock()

	afterClose := host.RuntimeStatus(context.Background(), spec)
	if afterClose.Online {
		t.Error("expected the stopped plugin to report its runtime unavailable")
	}
	if !strings.Contains(afterClose.Error, "is not running") {
		t.Errorf("expected the stopped plugin to report itself stopped, got %q", afterClose.Error)
	}
}

// TestClosedProviderStdoutBroadcastsTerminalError proves that when a provider's
// stdout stream ends while its process and stdin remain open, every waiter and every
// future caller receives the terminal read error immediately without hanging forever
// waiting for an answer that can never come.
func TestClosedProviderStdoutBroadcastsTerminalError(t *testing.T) {
	reg := newRegistry(t)
	reg.pollCancel()
	if err := reg.Install(context.Background(), writeSlowStatusPlugin(t, 0, true)); err != nil {
		t.Fatalf("install stdout-closed fixture: %v", err)
	}

	reg.mu.RLock()
	host := reg.hosts["slowprobe"]
	reg.mu.RUnlock()
	if host == nil {
		t.Fatal("expected fixture host to be installed")
	}
	spec := host.DeclaredRuntimes()[0]

	host.mu.Lock()
	pid := 0
	if host.cmd != nil && host.cmd.Process != nil {
		pid = host.cmd.Process.Pid
	}
	host.mu.Unlock()
	if pid == 0 {
		t.Fatal("expected live provider process")
	}

	// Call 1: triggers stdout close. The host pump observes EOF on stdout.
	res1 := host.RuntimeStatus(context.Background(), spec)
	if res1.Online {
		t.Errorf("call 1: expected offline on closed stdout")
	}
	if !strings.Contains(res1.Error, "EOF") {
		t.Errorf("call 1: expected EOF error, got %q", res1.Error)
	}

	// Drop probe cache so Call 2 performs a real RPC round-trip.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	host.mu.Unlock()

	// Call 2: stdin is still open and write succeeds, but the closed stdout pump must
	// immediately broadcast its terminal failure without blocking or hanging.
	start := time.Now()
	res2 := host.RuntimeStatus(context.Background(), spec)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("call 2 waited %v on a stream whose stdout was already closed", elapsed)
	}
	if res2.Online {
		t.Errorf("call 2: expected offline")
	}
	if !strings.Contains(res2.Error, "EOF") {
		t.Errorf("call 2: expected broadcast EOF error, got %q", res2.Error)
	}

	// Drop probe cache so Call 3 verifies the terminal state persists for every future caller.
	host.mu.Lock()
	host.probes = map[string]runtimeProbe{}
	host.mu.Unlock()

	start = time.Now()
	res3 := host.RuntimeStatus(context.Background(), spec)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("call 3 waited %v on persistent terminal stream", elapsed)
	}
	if res3.Online {
		t.Errorf("call 3: expected offline")
	}
	if !strings.Contains(res3.Error, "EOF") {
		t.Errorf("call 3: expected broadcast EOF error, got %q", res3.Error)
	}

	// The process itself is still alive with its stdin open.
	if !pluginProcessAlive(pid) {
		t.Errorf("expected provider process %d to stay alive with open stdin", pid)
	}

	// Stopping registry tears down the process completely.
	if err := reg.Close(); err != nil {
		t.Fatalf("close registry: %v", err)
	}
	gone := time.Now().Add(5 * time.Second)
	for pluginProcessAlive(pid) {
		if time.Now().After(gone) {
			t.Fatalf("provider process %d survived registry close", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
