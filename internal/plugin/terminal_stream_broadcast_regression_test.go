package plugin

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// TestTerminalStreamEndFailsEveryInflightRuntimeCaller pins the boundary that the
// end of a process generation's response stream is a fact every caller of that
// generation observes at once. The terminal read error is broadcast to the whole
// generation, so no caller already waiting for a round trip, and no caller queued
// behind it, is left waiting for a reply that can never arrive.
//
// The regression drives a real provider process whose stdout ends while its process
// and stdin stay open, with three independent status probes already in flight:
//
//   - every consumer fails with the terminal read error;
//   - every consumer fails promptly, far inside its own probe deadline, rather than
//     burning the full runtimeStatusTimeout and then reporting its own timeout as
//     the cause of a stream that had already ended;
//   - the provider is still alive after the stream ended, so what the consumers saw
//     was the stream's terminal error and not a process death or a broken stdin, and
//     Registry.Close still reaps that process instead of hanging on it.
//
// Without the broadcast, an exchange that already sent its frame waits on the
// generation's lines and teardown signal, neither of which can ever fire while the
// child lives on with its stdin open, so the caller is parked until its own context
// deadline expires.
func TestTerminalStreamEndFailsEveryInflightRuntimeCaller(t *testing.T) {
	const inflightConsumers = 3
	// Every consumer must be released long before its own deadline, which is
	// runtimeStatusTimeout.
	const consumerBudget = 1 * time.Second

	reg := newRegistry(t)
	// Runtime polling probes the generation on its own and would consume the
	// fixture's stdout close before this test's consumers are in flight.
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

	// Hold the generation's single exchange slot, so every consumer below is already
	// inside its round trip when the stream ends instead of racing the first one.
	slot := host.exchangeSlot()
	slot <- struct{}{}

	type outcome struct {
		id   int
		took time.Duration
		spec model.RuntimeSpec
	}
	results := make(chan outcome, inflightConsumers)
	var wg sync.WaitGroup
	for i := 1; i <= inflightConsumers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			began := time.Now()
			res := host.RuntimeStatus(context.Background(), spec)
			results <- outcome{id: id, took: time.Since(began), spec: res}
		}(i)
	}

	// Bounded settle: a consumer's only work before the slot is in-memory, so all of
	// them are queued well inside this window. Releasing the slot lets the first one
	// reach the provider, whose stdout ends without answering that probe or any later
	// one, which is the terminal stream event under test.
	time.Sleep(200 * time.Millisecond)
	<-slot

	returned := make(chan struct{})
	go func() {
		wg.Wait()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Fatal("a caller was still waiting for a reply long after the response stream ended")
	}
	close(results)

	seen := 0
	for res := range results {
		seen++
		if res.spec.Online {
			t.Errorf("consumer %d: expected offline after the response stream ended", res.id)
		}
		if !strings.Contains(res.spec.Error, "EOF") {
			t.Errorf("consumer %d: expected the terminal read error, got %q", res.id, res.spec.Error)
		}
		if strings.Contains(res.spec.Error, "write rpc request") {
			t.Errorf("consumer %d: the ended response stream must not be reported as a broken request pipe, got %q", res.id, res.spec.Error)
		}
		if strings.Contains(res.spec.Error, "deadline") {
			t.Errorf("consumer %d: the stream's terminal error must not surface as its own timeout, got %q", res.id, res.spec.Error)
		}
		if res.took > consumerBudget {
			t.Errorf("consumer %d waited %v on a stream that had already ended, past its own %v deadline", res.id, res.took, runtimeStatusTimeout)
		}
	}
	if seen != inflightConsumers {
		t.Fatalf("expected %d consumer results, got %d", inflightConsumers, seen)
	}

	// The stream ended, not the process: the provider is still alive with its stdin
	// open, which is what makes this the broadcast case rather than a process exit.
	if !pluginProcessAlive(pid) {
		t.Errorf("expected provider process %d to outlive its response stream", pid)
	}

	// Teardown must still complete and reap that process.
	closed := make(chan error, 1)
	go func() { closed <- reg.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("close registry: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Registry.Close deadlocked after the response stream ended")
	}
	gone := time.Now().Add(5 * time.Second)
	for pluginProcessAlive(pid) {
		if time.Now().After(gone) {
			t.Fatalf("provider process %d survived registry close", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
