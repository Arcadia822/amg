//go:build unix

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The regression these tests pin: one owned native invocation that stalls must
// not hold the provider's request loop, and cancelling it must end the whole
// invocation, not only the direct child.
//
// Owning the direct child is not enough. With a zero WaitDelay, exec reads the
// invocation's stdout/stderr pipe until EOF, and a descendant that outlives the
// direct child — a backgrounded child, or an SSH ProxyCommand child — never
// closes it. ConnectTimeout does not cover that either: the connection was
// established, so ssh has nothing left to time out.

// stalledBody is a stand-in for a native CLI whose target stopped answering. It
// holds stdout and stderr open in itself and in a descendant of its own, and
// records both pids, so a test can prove the whole invocation group was
// cancelled rather than only one process in it.
// A stand-in that is exec'd directly rather than through a shell needs its own
// shebang: exec of a script without one fails with ENOEXEC, which would look
// like a target that never answered instead of a stand-in that never started.
func stalledBody(pidFile string) string {
	return "#!/bin/sh\nsleep 300 &\necho \"$$ $!\" > " + shellQuote(pidFile) + "\nsleep 300\n"
}

func parsePIDs(raw string) []int {
	var pids []int
	for _, field := range strings.Fields(raw) {
		if pid, err := strconv.Atoi(field); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

func pidAlive(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}

// awaitPIDFile waits for a stalled invocation's readiness handshake: the pids it
// recorded on disk. Waiting for that evidence instead of guessing a startup
// delay is what makes these tests deterministic — a cancel is never issued, and
// a probe is never judged, before the processes it must reach provably exist.
func awaitPIDFile(t *testing.T, path string) []int {
	t.Helper()
	deadline := time.Now().Add(probeHangGuard)
	for time.Now().Before(deadline) {
		if raw, err := os.ReadFile(path); err == nil {
			if pids := parsePIDs(string(raw)); len(pids) >= 2 {
				// Whatever the assertions do next, this test reclaims the processes
				// its own stand-in started: a failed assertion must not leave a
				// stalling process behind for the rest of the run.
				t.Cleanup(func() {
					for _, pid := range pids {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				})
				return pids
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the stalled invocation never reported its pids")
	return nil
}

// recordedPIDs returns the pids a stalled stand-in recorded, if it recorded any
// before the invocation was ended, and reclaims them when the test ends whatever
// its assertions do. It never fails: a probe that is bounded by its own deadline
// can end the stand-in before it ever reached the readiness handshake, and
// waiting for a pid file after that bound could only ever time out.
func recordedPIDs(t *testing.T, path string) []int {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	pids := parsePIDs(string(raw))
	if len(pids) == 0 {
		return nil
	}
	t.Cleanup(func() {
		for _, pid := range pids {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return pids
}

// waitForExit asserts a pid is gone, so a cancellation can be told apart from a
// cancel that only killed the direct child.
func waitForExit(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(probeHangGuard)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("pid %d is still alive after the invocation was cancelled", pid)
}

// TestStatusProbeOfStalledTargetIsBoundedAndOffline is the provider-level
// contract: a read-only probe against a target that never answers must report
// the target offline with a visible reason, inside the provider's own bound.
//
// The probe's own bound is what ends the invocation, so the stand-in can be
// ended before it ever reached its readiness handshake: "never answered" also
// covers a CLI that never got to start, and no pid file is written in that case.
// The group-cleanup obligation is asserted here on the pids the stand-in did
// record, and proved outright by
// TestStatusProbeCancellationKillsTheWholeInvocationGroup, which waits for the
// recorded readiness and only then cancels.
func TestStatusProbeOfStalledTargetIsBoundedAndOffline(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pids")
	script := writeScript(t, t.TempDir(), "tern", stalledBody(pidFile))
	provider, _, _ := newTestProvider(t, withLocalTern(script, nil))

	res, elapsed := probeStatus(t, provider, RuntimeIDLocal)
	if res.Online {
		t.Fatalf("a stalled target must not be reported online: %+v", res)
	}
	if res.State != "unreachable" {
		t.Errorf("state = %q, want unreachable", res.State)
	}
	if res.Detail == "" {
		t.Errorf("an offline probe must carry its own detail")
	}
	if elapsed > statusAnswerBudget {
		t.Errorf("probe took %v, above the budget %v", elapsed, statusAnswerBudget)
	}

	// The stand-in may have been ended inside the probe's own bound, before it
	// ever recorded its readiness. Whatever pid it did record must be gone: the
	// bound takes the whole invocation group with it.
	for _, pid := range recordedPIDs(t, pidFile) {
		waitForExit(t, pid)
	}
}

// TestStatusProbeCancellationKillsTheWholeInvocationGroup covers a live native
// invocation whose target stopped answering, with a descendant of it holding the
// stdout/stderr pipe this caller is blocked on. A cancel that signals only the
// direct child leaves that descendant alive and the caller waiting — the shape
// the live handshake stalled in.
func TestStatusProbeCancellationKillsTheWholeInvocationGroup(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pids")
	script := writeScript(t, t.TempDir(), "tern", stalledBody(pidFile))
	provider, _, _ := newTestProvider(t, withLocalTern(script, nil))
	target, err := provider.config.ResolveTarget(RuntimeIDLocal)
	if err != nil {
		t.Fatalf("failed to resolve local target: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{}, 1)
	go func() {
		_, _, _ = provider.client.CheckStatus(ctx, target)
		done <- struct{}{}
	}()

	pids := awaitPIDFile(t, pidFile)
	start := time.Now()
	cancel()

	select {
	case <-done:
		if elapsed := time.Since(start); elapsed > statusAnswerBudget {
			t.Errorf("a cancelled probe took %v, above the budget %v", elapsed, statusAnswerBudget)
		}
	case <-time.After(probeHangGuard):
		t.Fatalf("the cancelled probe never returned")
	}

	for _, pid := range pids {
		waitForExit(t, pid)
	}
}

// TestRequestStatusLookupIsBoundedAndAnswersUnknown covers the other read-only
// entry point. Settling a request that dispatched its session create also reads
// native evidence, so an unreachable target must not be able to make that query
// hold the provider — and because a dispatched session may really exist, a
// bounded lookup may only ever be inconclusive.
func TestRequestStatusLookupIsBoundedAndAnswersUnknown(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pids")
	script := writeScript(t, t.TempDir(), "tern", stalledBody(pidFile))
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	req := RuntimeCreateRequest{RequestID: "rtreq_stalled", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	// Only a record that shows a dispatched session create is settled against
	// native evidence at all, so this is the state the lookup must be bounded in.
	if err := journal.RecordState(req.RequestID, journalStateDispatched, "", nil, ""); err != nil {
		t.Fatalf("failed to record the dispatch: %v", err)
	}

	type answered struct {
		res     RuntimeCreateResult
		err     error
		elapsed time.Duration
	}
	done := make(chan answered, 1)
	go func() {
		start := time.Now()
		res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
			RuntimeID: RuntimeIDLocal,
			RequestID: req.RequestID,
		})
		done <- answered{res, err, time.Since(start)}
	}()

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("unexpected error: %v", got.err)
		}
		if got.elapsed > requestStatusBudget {
			t.Errorf("lookup took %v, above the budget %v", got.elapsed, requestStatusBudget)
		}
		if got.res.Status != RuntimeStatusUnknown {
			t.Errorf("an unreadable target must leave the outcome unknown, got %q", got.res.Status)
		}
		if rec, _ := journal.GetRecord(req.RequestID); rec == nil || rec.State != journalStateDispatched {
			t.Errorf("a bounded lookup must not promote the record, got %+v", rec)
		}
	case <-time.After(probeHangGuard):
		t.Fatalf("the request-status lookup never returned")
	}

	// A lookup bounded by its own deadline ends the invocation the same way, so
	// only the pids the stand-in did record are asserted: they must be gone.
	for _, pid := range recordedPIDs(t, pidFile) {
		waitForExit(t, pid)
	}
}

// TestStatusProbeReleasesWhenOnlyADescendantHoldsThePipe covers the hazard the
// pipe bound exists for, with no cancellation pending at all: the direct child
// exits at once and leaves a descendant holding the pipe, so nothing would ever
// write the EOF the caller waits for.
//
// The descendant is deliberately not killed by the code under test — it is not
// the invocation's own child by the time the invocation ends — so the test both
// proves it was still alive when the probe returned, and removes it itself.
func TestStatusProbeReleasesWhenOnlyADescendantHoldsThePipe(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pids")
	body := "#!/bin/sh\nsleep 300 &\necho $! >> " + shellQuote(pidFile) + "\nprintf '%s\\n' 'tern 9.9.9 (fake)'\nexit 0\n"
	script := writeScript(t, t.TempDir(), "tern", body)
	provider, _, _ := newTestProvider(t, withLocalTern(script, nil))

	res, elapsed := probeStatus(t, provider, RuntimeIDLocal)
	if elapsed > statusAnswerBudget {
		t.Errorf("probe took %v, above the budget %v", elapsed, statusAnswerBudget)
	}
	if res.Detail == "" {
		t.Errorf("the probe must report what it observed: %+v", res)
	}

	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("the stand-in CLI never recorded its descendant: %v", err)
	}
	descendants := parsePIDs(string(raw))
	if len(descendants) == 0 {
		t.Fatalf("no descendant pid was recorded")
	}

	alive := false
	for _, pid := range descendants {
		if pidAlive(pid) {
			alive = true
		}
		// The descendant outlives the invocation by design, so the test ends it.
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	if !alive {
		t.Errorf("the pipe holder had already exited, so this test proved nothing about the pipe bound")
	}
	for _, pid := range descendants {
		waitForExit(t, pid)
	}
}
